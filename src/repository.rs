//! The features held, and what happens as they arrive (featurehub-protocol.yaml `repository`).

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use serde_json::Value;
use tokio::sync::watch;

use crate::model::{why_invalid, FeatureState};

/// Whether the features held can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    /// No features have arrived.
    NotReady,
    /// Features are held, and are current.
    Ready,
    /// Features are held, and can be used, but may not be current. Code that waits for the first features must go on for
    /// this as well as for `Ready`.
    Stale,
    /// The connection was rejected before any features arrived. Final.
    Failed,
}

/// Where features came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// FeatureHub, your own server, or a custom transport.
    FeatureHub,
    /// A feature store, by its name (such as `local-yaml-store`). End the name of a store of your own in `-store`, as
    /// FeatureHub's other SDKs tell stores by that; here it is a store whatever its name. A transport's features are
    /// never a store's: they are [`FeatureHub`](Self::FeatureHub).
    Store(&'static str),
}

/// Something that happened to a [`FeatureRepository`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum RepositoryEvent {
    /// Readiness changed. A listener is told only if it has not changed again by the listener's turn: it is told of the
    /// last change instead. So it can be told `Stale` without being told `Ready` first: both mean that there are features
    /// to use.
    Readiness(Readiness),
    /// The connection has permanently failed: no more features will arrive.
    ConnectionFailed,
    /// FeatureHub has stopped updating the environment: no more features will arrive.
    EnvironmentStale,
    /// Features changed after the first full set.
    FeaturesChanged {
        /// The keys of every feature that changed.
        changed: Vec<String>,
        /// Those of them that changed in FeatureHub, rather than only being evaluated for another context.
        updated: Vec<String>,
    },
    /// A full set arrived, whether or not it changed anything.
    FeaturesReceived(Vec<Arc<FeatureState>>, Source),
    /// One feature arrived, whether or not it changed anything.
    FeatureReceived(Arc<FeatureState>, Source),
    /// A feature was deleted, whether or not it was held.
    FeatureDeleted {
        /// Its id, if it was given.
        id: Option<String>,
        /// Its key, if it was given.
        key: Option<String>,
        /// Who deleted it.
        source: Source,
    },
}

type Listener = Arc<dyn Fn(&RepositoryEvent) + Send + Sync>;
pub(crate) type Features = Arc<HashMap<String, Arc<FeatureState>>>;

/// The context a source is sent, when it evaluates the features itself.
#[derive(Debug, Default)]
pub(crate) struct SourceContext {
    /// The `x-featurehub` header; empty for no context.
    pub(crate) header: String,
    pub(crate) attributes: BTreeMap<String, Vec<String>>,
    /// Counts the changes of context, so that a late answer for an earlier one is known.
    pub(crate) epoch: u64,
}

/// The state others wait on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Status {
    pub(crate) readiness: Readiness,
    pub(crate) connection_failed: bool,
    pub(crate) environment_stale: bool,
    /// A full set has been received.
    pub(crate) has_features: bool,
    /// The features of a new context have not arrived.
    pub(crate) awaiting_context: bool,
    /// The source has sent a full set for the context. Until it has, those held are a store's.
    pub(crate) fetched: bool,
    pub(crate) epoch: u64,
}

impl Status {
    /// The features held are the last context's: the new one's full set, which replaces them, has not arrived.
    fn holds_the_last_contexts(&self) -> bool {
        self.has_features && self.awaiting_context
    }

    /// Nothing will bring the features up to date again.
    pub(crate) fn stopped(&self) -> bool {
        self.connection_failed || self.environment_stale
    }
}

struct State {
    features: Features,
    status: Status,
    context: Arc<SourceContext>,
    /// The header of the context the features held belong to.
    held_for: String,
    /// The application has asked for a context's features.
    context_chosen: bool,
    /// The source has sent a full set, for whatever context.
    source_answered: bool,
    next_listener: u64,
    /// The provider's own listener, told as things happen: it only passes them on.
    own: Listeners,
    /// The application's, and its stores'.
    applications: Listeners,
}

#[derive(Default)]
struct Listeners {
    listeners: Vec<(u64, Listener)>,
    /// Events not delivered yet, each with the listeners there were when it happened.
    queue: VecDeque<(Vec<(u64, Listener)>, RepositoryEvent)>,
    /// How many changes of readiness have been queued, and how many of those have been taken from the queue: the one
    /// being delivered is still true if they are the same.
    readiness_changes: (u64, u64),
    delivering: bool,
}

impl Listeners {
    fn push(&mut self, event: RepositoryEvent) {
        if self.listeners.is_empty() {
            return;
        }
        self.readiness_changes.0 += u64::from(matches!(event, RepositoryEvent::Readiness(_)));
        self.queue.push_back((self.listeners.clone(), event));
    }

    /// Gives the listener back, to be dropped once the lock is released.
    #[must_use]
    fn remove(&mut self, id: u64) -> Option<(u64, Listener)> {
        let index = self.listeners.iter().position(|(other, _)| *other == id)?;
        Some(self.listeners.remove(index))
    }

    /// Whether there is something to deliver that nothing is delivering: the caller then is.
    fn begin(&mut self) -> bool {
        let begins = !self.delivering && !self.queue.is_empty();
        self.delivering |= begins;
        begins
    }
}

/// Which of the listeners.
type Whose = fn(&mut State) -> &mut Listeners;

/// The local store of features that flags are resolved from. Transports and stores fill it.
pub struct FeatureRepository {
    state: Mutex<State>,
    status: watch::Sender<Status>,
    myself: Weak<Self>,
}

/// Follows a repository until it is dropped.
#[must_use = "the listener is removed when this is dropped"]
pub struct RepositorySubscription {
    repository: Weak<FeatureRepository>,
    id: u64,
}

impl Drop for RepositorySubscription {
    fn drop(&mut self) {
        if let Some(repository) = self.repository.upgrade() {
            let mut state = repository.lock();
            let own = state.own.remove(self.id);
            let applications = state.applications.remove(self.id);
            // what a listener holds is the application's, and can use the repository as it is dropped: the last clone of
            // the provider does
            drop(state);
            drop((own, applications));
        }
    }
}

impl FeatureRepository {
    pub(crate) fn new() -> Arc<Self> {
        let status = Status {
            readiness: Readiness::NotReady,
            connection_failed: false,
            environment_stale: false,
            has_features: false,
            awaiting_context: false,
            fetched: false,
            epoch: 0,
        };
        Arc::new_cyclic(|myself| Self {
            state: Mutex::new(State {
                features: Arc::default(),
                status,
                context: Arc::default(),
                held_for: String::new(),
                context_chosen: false,
                source_answered: false,
                next_listener: 0,
                own: Listeners::default(),
                applications: Listeners::default(),
            }),
            status: watch::Sender::new(status),
            myself: myself.clone(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // --- reading ---

    /// Whether features are held, and current.
    pub fn readiness(&self) -> Readiness {
        self.lock().status.readiness
    }

    /// Whether the connection has permanently failed.
    pub fn is_connection_failed(&self) -> bool {
        self.lock().status.connection_failed
    }

    /// Whether FeatureHub has stopped updating the environment.
    pub fn is_environment_stale(&self) -> bool {
        self.lock().status.environment_stale
    }

    /// Every feature held.
    pub fn features(&self) -> Vec<Arc<FeatureState>> {
        self.view().values().cloned().collect()
    }

    /// The feature with this key.
    pub fn feature(&self, key: &str) -> Option<Arc<FeatureState>> {
        self.view().get(key).cloned()
    }

    /// The attributes of the context the source is to evaluate features for, each a list of strings. Empty if
    /// strategies are evaluated here instead.
    pub fn context_attributes(&self) -> BTreeMap<String, Vec<String>> {
        self.context().attributes.clone()
    }

    /// The same context as FeatureHub's `x-featurehub` header, if it has any attributes.
    pub fn context_header(&self) -> Option<String> {
        Some(self.context().header.clone()).filter(|header| !header.is_empty())
    }

    pub(crate) fn view(&self) -> Features {
        self.lock().features.clone()
    }

    pub(crate) fn context(&self) -> Arc<SourceContext> {
        self.lock().context.clone()
    }

    pub(crate) fn status(&self) -> Status {
        self.lock().status
    }

    /// Sees every change of status.
    pub(crate) fn watch(&self) -> watch::Receiver<Status> {
        self.status.subscribe()
    }

    /// The features, if they are those of the context with this header. While a change of context is waiting for
    /// its features, no context is served; once the source has stopped, only the one the features belong to is.
    pub(crate) fn view_for(&self, header: &str) -> Option<Features> {
        self.current_view_for(header).1
    }

    /// Whether the context is the one with this header, and its features as [`view_for`](Self::view_for) gives them.
    pub(crate) fn current_view_for(&self, header: &str) -> (bool, Option<Features>) {
        let state = self.lock();
        let serves = state.status.has_features
            && if state.status.stopped() {
                state.held_for == header
            } else {
                state.context.header == header && !state.status.awaiting_context
            };
        (state.context.header == header, serves.then(|| state.features.clone()))
    }

    // --- listening ---

    /// Calls `listener` for everything that happens from now on, in order, until the subscription is dropped.
    ///
    /// If the connection has already failed, or the environment is stale, it is told so at once.
    ///
    /// Where there is a Tokio runtime, listeners are called on a thread of their own, one at a time, soon after what they
    /// are told of. So a listener may block, change the context, or read a flag and wait for it (with the runtime's
    /// [`Handle::block_on`](tokio::runtime::Handle::block_on)); only the listeners after it wait meanwhile. Nothing
    /// waits for a listener to finish: not closing the provider, nor the end of the runtime.
    pub fn subscribe(
        self: &Arc<Self>,
        listener: impl Fn(&RepositoryEvent) + Send + Sync + 'static,
    ) -> RepositorySubscription {
        self.add_listener(Arc::new(listener), |state| &mut state.applications)
    }

    /// For the provider itself: `listener` is called as things happen, so it must not wait for anything.
    pub(crate) fn subscribe_own(
        self: &Arc<Self>,
        listener: impl Fn(&RepositoryEvent) + Send + Sync + 'static,
    ) -> RepositorySubscription {
        self.add_listener(Arc::new(listener), |state| &mut state.own)
    }

    fn add_listener(self: &Arc<Self>, listener: Listener, whose: Whose) -> RepositorySubscription {
        let mut state = self.lock();
        let id = state.next_listener;
        state.next_listener += 1;
        let Status { connection_failed, environment_stale, .. } = state.status;
        let listeners = whose(&mut state);
        for (happened, event) in [
            (connection_failed, RepositoryEvent::ConnectionFailed),
            (environment_stale, RepositoryEvent::EnvironmentStale),
        ] {
            if happened {
                listeners.queue.push_back((vec![(id, listener.clone())], event));
            }
        }
        listeners.listeners.push((id, listener));
        self.publish(state, Vec::new());
        RepositorySubscription { repository: Arc::downgrade(self), id }
    }

    /// Ends a change made under the lock: publishes the status, then has the events delivered.
    fn publish<'a>(&'a self, mut state: MutexGuard<'a, State>, events: Vec<RepositoryEvent>) {
        let status = state.status;
        self.status.send_if_modified(|current| std::mem::replace(current, status) != status);
        for event in events {
            state.own.push(event.clone());
            state.applications.push(event);
        }
        let own = state.own.begin();
        let applications = state.applications.begin();
        drop(state);
        if own {
            self.deliver(|state| &mut state.own);
        }
        if applications {
            // Whatever made the change can hold what a listener needs, such as the turn to change the context or to make
            // a request. It is also often a task of a runtime, and a listener that waits would keep that thread from the
            // tasks that this change has just woken. So they are called on another thread, and not one of the runtime's
            // own for blocking work, as it does not end before those do (`no_locks`)
            let runtime = tokio::runtime::Handle::try_current().ok();
            let on_a_thread = runtime.zip(self.myself.upgrade()).is_some_and(|(runtime, repository)| {
                let deliver = move || {
                    let _runtime = runtime.enter(); // so that a listener can start tasks
                    repository.deliver(|state| &mut state.applications);
                };
                std::thread::Builder::new().name("featurehub-listeners".into()).spawn(deliver).is_ok()
            });
            if !on_a_thread {
                self.deliver(|state| &mut state.applications);
            }
        }
    }

    /// Delivers what is queued, with no lock held, so that listeners may call the repository. Events are delivered in
    /// order, by one thread at a time.
    fn deliver(&self, whose: Whose) {
        let mut state = self.lock();
        while let Some((listeners, event)) = whose(&mut state).queue.pop_front() {
            let is_readiness = matches!(event, RepositoryEvent::Readiness(_));
            whose(&mut state).readiness_changes.1 += u64::from(is_readiness);
            drop(state);
            for (id, listener) in listeners {
                {
                    // another listener, or another thread, may have changed it meanwhile, or dropped the subscription
                    let mut state = self.lock();
                    let now = whose(&mut state);
                    let (queued, taken) = now.readiness_changes;
                    if is_readiness && queued != taken {
                        break;
                    }
                    if !now.listeners.iter().any(|(other, _)| *other == id) {
                        continue;
                    }
                }
                if catch_unwind(AssertUnwindSafe(|| listener(&event))).is_err() {
                    log::error!("a FeatureHub repository listener panicked");
                }
            }
            state = self.lock();
        }
        whose(&mut state).delivering = false;
    }

    // --- filling ---

    /// What a [`Transport`](crate::Transport) that sends the context fills the repository through: one for each
    /// request or connection, taken before it is made. It has the context to send, and ignores what arrives for it once
    /// the context has changed.
    pub fn receiver(self: &Arc<Self>) -> ContextReceiver {
        ContextReceiver { repository: self.clone(), context: self.context(), source: Source::FeatureHub }
    }

    /// A full set of features, which replaces those held.
    pub fn set_features(&self, features: Vec<FeatureState>, source: Source) {
        self.set_features_at(None, features, source);
    }

    /// Applies an event of FeatureHub's own stream (`features`, `feature`, `delete_feature`, `config`, `failure` and so
    /// on) with its data, for a transport that relays them as they are. `false` means to stop: nothing more will come.
    pub fn apply_event(&self, name: &str, data: &str) -> bool {
        self.apply_event_at(None, name, data) != Applied::Stop
    }

    pub(crate) fn apply_event_at(&self, epoch: Option<u64>, name: &str, data: &str) -> Applied {
        let data = || serde_json::from_str::<Value>(data).ok();
        match name {
            "features" => match data().as_ref().and_then(decode_features) {
                Some(features) => {
                    if self.set_features_at(epoch, features, Source::FeatureHub) {
                        return Applied::FullSet;
                    }
                }
                None => return unreadable(name),
            },
            "feature" => match data().filter(Value::is_object) {
                Some(feature) => match serde_json::from_value(feature) {
                    Ok(feature) => {
                        self.set_feature_at(epoch, feature, Source::FeatureHub);
                    }
                    Err(error) => log::warn!("skipped an invalid feature: {}", why_invalid(&error)),
                },
                None => return unreadable(name),
            },
            "delete_feature" => match data().filter(Value::is_object) {
                Some(feature) => {
                    let field =
                        |name| feature.get(name).and_then(Value::as_str).filter(|text| !text.is_empty());
                    let (id, key) = (field("id"), field("key"));
                    if id.or(key).is_some() {
                        self.delete_feature_at(epoch, id, key, Source::FeatureHub);
                    }
                }
                None => return unreadable(name),
            },
            // any edge.stale key, whatever its value
            "config" if data().is_some_and(|data| data.get("edge.stale").is_some()) => {
                if self.mark_environment_stale_at(epoch) {
                    return Applied::Stop;
                }
            }
            "failure" => {
                if !self.connection_failed_at(epoch) {
                    return Applied::Other; // an earlier context's
                }
                log::error!("FeatureHub refused the connection");
                return Applied::Stop;
            }
            _ => {} // an ack, a bye or anything else, whatever its data: a heartbeat's is not an object
        }
        Applied::Other
    }

    /// A full set fetched for the context of an epoch: ignored, and `false`, if that is no longer the context.
    pub(crate) fn set_features_at(
        &self,
        epoch: Option<u64>,
        features: Vec<FeatureState>,
        source: Source,
    ) -> bool {
        self.apply_set(self.lock(), epoch, features, source)
    }

    /// A full set that only does until the source has sent one of its own: ignored, and `false`, if it has.
    pub(crate) fn set_features_before_the_source(&self, features: Vec<FeatureState>, source: Source) -> bool {
        let state = self.lock();
        !state.source_answered && self.apply_set(state, None, features, source)
    }

    fn apply_set<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        epoch: Option<u64>,
        features: Vec<FeatureState>,
        source: Source,
    ) -> bool {
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return false;
        }
        let features: Vec<Arc<FeatureState>> = features.into_iter().map(Arc::new).collect();
        let held = state.features.clone();
        let from_source = source == Source::FeatureHub;
        // what is held until a new context's features arrive is the last one's: none of it may stay, whatever its version
        let replaced = if state.status.awaiting_context { Features::default() } else { held.clone() };
        let set = merge(&replaced, &features, from_source, state.status.fetched);

        let mut events = vec![RepositoryEvent::FeaturesReceived(features, source)];
        if state.status.has_features {
            events.extend(changes(&held, &set, state.status.awaiting_context));
        }
        state.features = Arc::new(set);
        state.status.has_features = true;
        state.status.fetched |= from_source;
        state.source_answered |= from_source;
        // a store's features are the current context's too, so they end a change of context as the source's do
        state.held_for = state.context.header.clone();
        state.status.awaiting_context = false;
        let readiness = if state.status.stopped() { Readiness::Stale } else { Readiness::Ready };
        // a connection that failed before any features is final, whatever a store gives later
        if state.status.readiness != Readiness::Failed {
            events.extend(set_readiness(&mut state.status, readiness));
        }
        self.publish(state, events);
        true
    }

    /// One feature, added or updated.
    pub fn set_feature(&self, feature: FeatureState, source: Source) {
        self.set_feature_at(None, feature, source);
    }

    pub(crate) fn set_feature_at(&self, epoch: Option<u64>, feature: FeatureState, source: Source) -> bool {
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return false;
        }
        let feature = Arc::new(feature);
        let (from_source, fetched) = (source == Source::FeatureHub, state.status.fetched);
        let mut events = vec![RepositoryEvent::FeatureReceived(feature.clone(), source)];
        let before = state.features.clone();
        let renamed = held_under_another_key(&before, &feature);
        // the full set on its way has it too
        let accepted =
            !state.status.holds_the_last_contexts()
                && before.get(&feature.key).into_iter().chain(renamed).all(|held| {
                    replaces(&feature, held) && !out_of_date(&feature, held, from_source, fetched)
                });
        if accepted {
            let mut set = (*before).clone();
            if let Some(renamed) = renamed {
                set.remove(&renamed.key);
            }
            set.insert(feature.key.clone(), feature);
            events.extend(changes(&before, &set, state.status.awaiting_context));
            state.features = Arc::new(set);
        }
        self.publish(state, events);
        true
    }

    /// Removes a feature, by its id, its key, or both. A feature made again with the same key has another id, and is
    /// kept.
    pub fn delete_feature(&self, id: Option<&str>, key: Option<&str>, source: Source) {
        self.delete_feature_at(None, id, key, source);
    }

    pub(crate) fn delete_feature_at(
        &self,
        epoch: Option<u64>,
        id: Option<&str>,
        key: Option<&str>,
        source: Source,
    ) -> bool {
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return false;
        }
        let mut events = vec![RepositoryEvent::FeatureDeleted {
            id: id.map(Into::into),
            key: key.map(Into::into),
            source,
        }];
        let before = state.features.clone();
        // by its id, whatever its key is now: another feature may have been made with the key since, so the key only
        // does if one of them has no id
        let id = id.filter(|id| !id.is_empty());
        let deleted = before.values().find(|feature| id == Some(feature.id.as_str())).or_else(|| {
            before.get(key.unwrap_or_default()).filter(|feature| id.is_none() || feature.id.is_empty())
        });
        if let Some(deleted) = deleted.filter(|_| !state.status.holds_the_last_contexts()) {
            let mut set = (*before).clone();
            set.remove(&deleted.key);
            events.extend(changes(&before, &set, state.status.awaiting_context));
            state.features = Arc::new(set);
        }
        self.publish(state, events);
        true
    }

    /// The connection has permanently failed, and will bring nothing more.
    pub fn connection_failed(&self) {
        self.connection_failed_at(None);
    }

    /// Ignored, and `false`, if the epoch's context is no longer the context: the next one's request finds out for
    /// itself.
    pub(crate) fn connection_failed_at(&self, epoch: Option<u64>) -> bool {
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return false;
        }
        if state.status.connection_failed {
            return true;
        }
        state.status.connection_failed = true;
        let readiness = if state.status.has_features { Readiness::Stale } else { Readiness::Failed };
        let mut events: Vec<_> = set_readiness(&mut state.status, readiness).into_iter().collect();
        events.push(RepositoryEvent::ConnectionFailed);
        self.publish(state, events);
        true
    }

    /// FeatureHub will never update the environment again. The features held stay in use.
    pub fn mark_environment_stale(&self) {
        self.mark_environment_stale_at(None);
    }

    /// Ignored, and `false`, if the epoch's context is no longer the context.
    pub(crate) fn mark_environment_stale_at(&self, epoch: Option<u64>) -> bool {
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return false;
        }
        if state.status.environment_stale {
            return true;
        }
        state.status.environment_stale = true;
        let mut events = Vec::new();
        if state.status.readiness == Readiness::Ready {
            events.extend(set_readiness(&mut state.status, Readiness::Stale));
        }
        events.push(RepositoryEvent::EnvironmentStale);
        self.publish(state, events);
        log::warn!("the FeatureHub environment is stale: its features will not be updated again");
        true
    }

    /// The first context, set before any store is attached, unless the application has already asked for one: its
    /// features may be on their way, and something waiting for them.
    pub(crate) fn start_context(&self, header: &str, attributes: BTreeMap<String, Vec<String>>) {
        let mut state = self.lock();
        if state.context_chosen || state.status.fetched || state.context.header == header {
            return;
        }
        let epoch = state.context.epoch + 1;
        state.context = Arc::new(SourceContext { header: header.to_owned(), attributes, epoch });
        state.held_for = header.to_owned();
        state.status.epoch = epoch;
        self.publish(state, Vec::new());
    }

    /// Makes a context the one the source evaluates for. `false` if it already is.
    pub(crate) fn change_context(&self, header: &str, attributes: BTreeMap<String, Vec<String>>) -> bool {
        let mut state = self.lock();
        state.context_chosen = true;
        if state.context.header == header {
            return false;
        }
        let epoch = state.context.epoch + 1;
        state.context = Arc::new(SourceContext { header: header.to_owned(), attributes, epoch });
        state.status.epoch = epoch;
        state.status.awaiting_context = true;
        state.status.fetched = false;
        let mut events = Vec::new();
        if state.status.readiness == Readiness::Ready {
            events.extend(set_readiness(&mut state.status, Readiness::Stale));
        }
        self.publish(state, events);
        true
    }
}

/// Fills a [`FeatureRepository`] for one context: the one there was when [`FeatureRepository::receiver`] gave it.
///
/// An earlier request's features are from before the change, so once the context has changed everything given to it is
/// ignored. Each method gives `false` if so: the request can be abandoned.
#[derive(Clone)]
pub struct ContextReceiver {
    repository: Arc<FeatureRepository>,
    context: Arc<SourceContext>,
    source: Source,
}

impl ContextReceiver {
    /// Says where the features come from, for a [`FeatureStore`](crate::FeatureStore) that keeps each context's apart:
    /// it is [`Source::FeatureHub`] otherwise, as for a transport.
    #[must_use]
    pub fn with_source(mut self, source: Source) -> Self {
        self.source = source;
        self
    }

    /// The attributes to send, each a list of strings. Empty if strategies are evaluated here instead.
    pub fn context_attributes(&self) -> &BTreeMap<String, Vec<String>> {
        &self.context.attributes
    }

    /// The same context as FeatureHub's `x-featurehub` header, if it has any attributes.
    pub fn context_header(&self) -> Option<&str> {
        Some(self.context.header.as_str()).filter(|header| !header.is_empty())
    }

    /// Whether its context is still the one to fetch features for.
    pub fn is_current(&self) -> bool {
        self.repository.status().epoch == self.context.epoch
    }

    /// A full set of features, which replaces those held.
    pub fn set_features(&self, features: Vec<FeatureState>) -> bool {
        self.repository.set_features_at(Some(self.context.epoch), features, self.source.clone())
    }

    /// One feature, added or updated.
    pub fn set_feature(&self, feature: FeatureState) -> bool {
        self.repository.set_feature_at(Some(self.context.epoch), feature, self.source.clone())
    }

    /// Removes a feature, by its id, its key, or both.
    pub fn delete_feature(&self, id: Option<&str>, key: Option<&str>) -> bool {
        self.repository.delete_feature_at(Some(self.context.epoch), id, key, self.source.clone())
    }

    /// Applies an event of FeatureHub's own stream with its data, as [`FeatureRepository::apply_event`] does. `false`
    /// means to stop: the context has changed, or nothing more will come.
    pub fn apply_event(&self, name: &str, data: &str) -> bool {
        self.repository.apply_event_at(Some(self.context.epoch), name, data) != Applied::Stop
            && self.is_current()
    }

    /// The connection has permanently failed, and will bring nothing more.
    pub fn connection_failed(&self) -> bool {
        self.repository.connection_failed_at(Some(self.context.epoch))
    }

    /// FeatureHub will never update the environment again. The features held stay in use.
    pub fn mark_environment_stale(&self) -> bool {
        self.repository.mark_environment_stale_at(Some(self.context.epoch))
    }
}

/// What applying an event came to.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Applied {
    /// Every feature arrived, and was applied.
    FullSet,
    Other,
    /// Its features could not be read, so they are missing.
    Unreadable,
    /// Nothing more will come.
    Stop,
}

fn unreadable(name: &str) -> Applied {
    log::error!("could not read a {name} event");
    Applied::Unreadable
}

/// The update rule: an older version, or the same feature, does not replace the one held.
fn replaces(incoming: &FeatureState, held: &FeatureState) -> bool {
    incoming.version >= held.version && !incoming.same_as(held)
}

/// The feature held with the same id, if its key was another.
fn held_under_another_key<'h>(
    held: &'h HashMap<String, Arc<FeatureState>>,
    feature: &FeatureState,
) -> Option<&'h Arc<FeatureState>> {
    if feature.id.is_empty() || held.get(&feature.key).is_some_and(|held| held.id == feature.id) {
        return None;
    }
    held.values().find(|held| held.id == feature.id)
}

/// Whether a store's copy is from before the source renamed the feature held or changed its type, which FeatureHub does
/// without a new version. One under another key is, if it is older too: the rest of its set is from then as well. The
/// source's own features never are, nor is anything before the source has sent this context's: what is held then may be
/// another context's.
fn out_of_date(incoming: &FeatureState, held: &FeatureState, from_source: bool, fetched: bool) -> bool {
    !from_source
        && fetched
        && !held.id.is_empty()
        && incoming.id == held.id
        && match incoming.version.cmp(&held.version) {
            Ordering::Less => incoming.key != held.key,
            Ordering::Equal => incoming.key != held.key || incoming.feature_type != held.feature_type,
            Ordering::Greater => false,
        }
}

/// A full set, with the features held in place of those the update rule rejects.
fn merge(
    held: &HashMap<String, Arc<FeatureState>>,
    features: &[Arc<FeatureState>],
    from_source: bool,
    fetched: bool,
) -> HashMap<String, Arc<FeatureState>> {
    let by_id: HashMap<&str, &Arc<FeatureState>> =
        held.values().filter(|held| !held.id.is_empty()).map(|held| (held.id.as_str(), held)).collect();
    let renamed = |feature: &FeatureState| {
        by_id.get(feature.id.as_str()).copied().filter(|held| held.key != feature.key)
    };
    let accepts = |feature: &FeatureState, held: &FeatureState| {
        replaces(feature, held) && !out_of_date(feature, held, from_source, fetched)
    };

    // the features that a store has under their old keys: they stay as they are held
    let renamed_since = |feature: &FeatureState| {
        renamed(feature).filter(|held| out_of_date(feature, held, from_source, fetched))
    };
    let mut kept: Vec<_> = features.iter().filter_map(|feature| renamed_since(feature)).cloned().collect();
    let kept_ids: HashMap<String, String> =
        kept.iter().map(|feature| (feature.key.clone(), feature.id.clone())).collect();

    let mut set: HashMap<String, Arc<FeatureState>> = HashMap::with_capacity(features.len());
    for feature in features {
        if renamed_since(feature).is_some() {
            continue;
        }
        // nor does another feature that the store still has under one's new key replace it
        if !feature.id.is_empty() && kept_ids.get(&feature.key).is_some_and(|id| *id != feature.id) {
            kept.extend(renamed(feature).cloned());
            continue;
        }
        // a key can be there twice: the source's newest is used, but a store adds the one made again at its end
        if set.get(&feature.key).is_none_or(|other| !from_source || feature.version >= other.version) {
            set.insert(feature.key.clone(), feature.clone());
        }
    }

    // what the feature held under its key says of one, unless that has left the key or, in the source's own full set, was
    // deleted and made again with another id
    let in_its_way = |feature: &FeatureState, moved: &HashSet<String>| {
        held.get(&feature.key).filter(|current| {
            let made_again =
                from_source && current.id != feature.id && !current.id.is_empty() && !feature.id.is_empty();
            !made_again && !moved.contains(&current.id)
        })
    };
    // the ids that leave their keys free; the source's own set is applied whatever the keys were
    let mut moved: HashSet<String> = set
        .values()
        .filter(|feature| renamed(feature).is_some_and(|held| from_source || accepts(feature, held)))
        .map(|feature| feature.id.clone())
        .collect();
    // one whose new key is refused stays where it is, and that can refuse another its own
    loop {
        let refused: Vec<String> = set
            .values()
            .filter(|feature| moved.contains(&feature.id))
            .filter(|feature| in_its_way(feature, &moved).is_some_and(|current| !accepts(feature, current)))
            .map(|feature| feature.id.clone())
            .collect();
        if refused.is_empty() {
            break;
        }
        moved.retain(|id| !refused.contains(id));
    }
    set.retain(|_, feature| {
        let renamed = renamed(feature).filter(|_| !from_source);
        let current = in_its_way(feature, &moved);
        let accepted = renamed.into_iter().chain(current).all(|held| accepts(feature, held));
        if !accepted {
            kept.extend(renamed.into_iter().chain(current).cloned());
        }
        accepted
    });
    for feature in kept {
        set.entry(feature.key.clone()).or_insert(feature);
    }
    set
}

fn set_readiness(status: &mut Status, readiness: Readiness) -> Option<RepositoryEvent> {
    (std::mem::replace(&mut status.readiness, readiness) != readiness)
        .then_some(RepositoryEvent::Readiness(readiness))
}

/// What differs. With `new_context`, the features are the first for another context, so their values are expected to
/// differ, and only a different version or feature is an update.
fn changes(
    before: &HashMap<String, Arc<FeatureState>>,
    after: &HashMap<String, Arc<FeatureState>>,
    new_context: bool,
) -> Option<RepositoryEvent> {
    let mut changed = Vec::new();
    let mut updated = Vec::new();
    for (key, feature) in after {
        match before.get(key) {
            Some(held) if Arc::ptr_eq(held, feature) || held.same_as(feature) => {}
            Some(held) if new_context && held.version == feature.version && held.id == feature.id => {
                changed.push(key.clone());
            }
            _ => {
                changed.push(key.clone());
                updated.push(key.clone());
            }
        }
    }
    for key in before.keys().filter(|key| !after.contains_key(*key)) {
        changed.push(key.clone());
        updated.push(key.clone());
    }
    changed.sort();
    updated.sort();
    (!changed.is_empty()).then_some(RepositoryEvent::FeaturesChanged { changed, updated })
}

/// The features of a JSON list, without the entries that are not features. `None` if it is not a list.
pub(crate) fn decode_features(features: &Value) -> Option<Vec<FeatureState>> {
    let decode = |feature: &Value| match serde_json::from_value(feature.clone()) {
        Ok(feature) => Some(feature),
        Err(error) => {
            log::warn!("skipped an invalid feature: {}", why_invalid(&error));
            None
        }
    };
    Some(features.as_array()?.iter().filter_map(decode).collect())
}
