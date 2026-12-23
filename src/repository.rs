//! The features held, and what happens as they arrive (featurehub-protocol.yaml `repository`).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use serde_json::Value;
use tokio::sync::watch;

use crate::model::FeatureState;

/// Whether the features held can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    /// No features have arrived.
    NotReady,
    /// Features are held, and are current.
    Ready,
    /// Features are held, but may not be current.
    Stale,
    /// The connection was rejected before any features arrived. Final.
    Failed,
}

/// Where features came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// FeatureHub, your own server, or a custom transport.
    FeatureHub,
    /// A feature store, by its name (such as `local-yaml-store`).
    Store(&'static str),
}

/// Something that happened to a [`FeatureRepository`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum RepositoryEvent {
    /// Readiness changed.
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
    listeners: Vec<(u64, Listener)>,
    next_listener: u64,
    /// Events not delivered yet, each with the listeners there were when it happened.
    queue: VecDeque<(Vec<Listener>, RepositoryEvent)>,
    delivering: bool,
}

/// The local store of features that flags are resolved from. Transports and stores fill it.
pub struct FeatureRepository {
    state: Mutex<State>,
    status: watch::Sender<Status>,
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
            repository.lock().listeners.retain(|(id, _)| *id != self.id);
        }
    }
}

impl FeatureRepository {
    pub(crate) fn new() -> Self {
        let status = Status {
            readiness: Readiness::NotReady,
            connection_failed: false,
            environment_stale: false,
            has_features: false,
            awaiting_context: false,
            fetched: false,
            epoch: 0,
        };
        Self {
            state: Mutex::new(State {
                features: Arc::default(),
                status,
                context: Arc::default(),
                held_for: String::new(),
                context_chosen: false,
                listeners: Vec::new(),
                next_listener: 0,
                queue: VecDeque::new(),
                delivering: false,
            }),
            status: watch::Sender::new(status),
        }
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
        let state = self.lock();
        let serves = state.status.has_features
            && if state.status.stopped() {
                state.held_for == header
            } else {
                state.context.header == header && !state.status.awaiting_context
            };
        serves.then(|| state.features.clone())
    }

    // --- listening ---

    /// Calls `listener` for everything that happens from now on, in order, until the subscription is dropped.
    ///
    /// If the connection has already failed, or the environment is stale, it is told so at once.
    pub fn subscribe(
        self: &Arc<Self>,
        listener: impl Fn(&RepositoryEvent) + Send + Sync + 'static,
    ) -> RepositorySubscription {
        let listener: Listener = Arc::new(listener);
        let mut state = self.lock();
        let id = state.next_listener;
        state.next_listener += 1;
        for (happened, event) in [
            (state.status.connection_failed, RepositoryEvent::ConnectionFailed),
            (state.status.environment_stale, RepositoryEvent::EnvironmentStale),
        ] {
            if happened {
                state.queue.push_back((vec![listener.clone()], event));
            }
        }
        state.listeners.push((id, listener));
        self.publish(state, Vec::new());
        RepositorySubscription { repository: Arc::downgrade(self), id }
    }

    /// Ends a change made under the lock: publishes the status, then delivers the events with no lock held, so that
    /// listeners may call the repository. Events are delivered in order, by one thread at a time.
    fn publish<'a>(&'a self, mut state: MutexGuard<'a, State>, events: Vec<RepositoryEvent>) {
        let status = state.status;
        self.status.send_if_modified(|current| std::mem::replace(current, status) != status);
        for event in events {
            let listeners = state.listeners.iter().map(|(_, listener)| listener.clone()).collect();
            state.queue.push_back((listeners, event));
        }
        if state.delivering {
            return;
        }
        state.delivering = true;
        while let Some((listeners, event)) = state.queue.pop_front() {
            drop(state);
            for listener in listeners {
                if catch_unwind(AssertUnwindSafe(|| listener(&event))).is_err() {
                    log::error!("a FeatureHub repository listener panicked");
                }
            }
            state = self.lock();
        }
        state.delivering = false;
    }

    // --- filling ---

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
                    Ok(feature) => self.set_feature_at(epoch, feature, Source::FeatureHub),
                    Err(error) => log::warn!("skipped an invalid feature: {error}"),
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
                self.mark_environment_stale();
                return Applied::Stop;
            }
            "failure" => {
                log::error!("FeatureHub refused the connection");
                self.connection_failed();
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
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return false;
        }
        let features: Vec<Arc<FeatureState>> = features.into_iter().map(Arc::new).collect();
        let held = state.features.clone();
        let from_source = source == Source::FeatureHub;
        let mut set: HashMap<String, Arc<FeatureState>> = HashMap::with_capacity(features.len());
        for feature in &features {
            // a key can be there twice: the source's newest is used, but a store adds the one made again at its end
            let newest =
                set.get(&feature.key).is_none_or(|other| !from_source || feature.version >= other.version);
            if newest {
                set.insert(feature.key.clone(), feature.clone());
            }
        }
        for (key, feature) in &mut set {
            let Some(current) = held.get(key) else { continue };
            // in the source's own full set, a different id is a feature that was made again
            let made_again =
                from_source && current.id != feature.id && !current.id.is_empty() && !feature.id.is_empty();
            if !made_again && !replaces(feature, current) {
                *feature = current.clone();
            }
        }

        let mut events = vec![RepositoryEvent::FeaturesReceived(features, source)];
        if state.status.has_features {
            events.extend(changes(&held, &set, state.status.awaiting_context));
        }
        state.features = Arc::new(set);
        state.status.has_features = true;
        state.status.fetched |= from_source;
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

    pub(crate) fn set_feature_at(&self, epoch: Option<u64>, feature: FeatureState, source: Source) {
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return;
        }
        let feature = Arc::new(feature);
        let mut events = vec![RepositoryEvent::FeatureReceived(feature.clone(), source)];
        if state.features.get(&feature.key).is_none_or(|held| replaces(&feature, held)) {
            let before = state.features.clone();
            let mut set = (*before).clone();
            set.insert(feature.key.clone(), feature);
            events.extend(changes(&before, &set, state.status.awaiting_context));
            state.features = Arc::new(set);
        }
        self.publish(state, events);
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
    ) {
        let mut state = self.lock();
        if epoch.is_some_and(|epoch| epoch != state.context.epoch) {
            return;
        }
        let mut events = vec![RepositoryEvent::FeatureDeleted {
            id: id.map(Into::into),
            key: key.map(Into::into),
            source,
        }];
        let before = state.features.clone();
        // another feature may have been made with the key since, so an id is compared if there are two
        let deleted = before.values().find(|feature| match id {
            Some(id) if !feature.id.is_empty() => feature.id == id,
            _ => key == Some(feature.key.as_str()),
        });
        if let Some(deleted) = deleted {
            let mut set = (*before).clone();
            set.remove(&deleted.key);
            events.extend(changes(&before, &set, state.status.awaiting_context));
            state.features = Arc::new(set);
        }
        self.publish(state, events);
    }

    /// The connection has permanently failed, and will bring nothing more.
    pub fn connection_failed(&self) {
        let mut state = self.lock();
        if state.status.connection_failed {
            return;
        }
        state.status.connection_failed = true;
        let readiness = if state.status.has_features { Readiness::Stale } else { Readiness::Failed };
        let mut events: Vec<_> = set_readiness(&mut state.status, readiness).into_iter().collect();
        events.push(RepositoryEvent::ConnectionFailed);
        self.publish(state, events);
    }

    /// FeatureHub will never update the environment again. The features held stay in use.
    pub fn mark_environment_stale(&self) {
        let mut state = self.lock();
        if state.status.environment_stale {
            return;
        }
        log::warn!("the FeatureHub environment is stale: its features will not be updated again");
        state.status.environment_stale = true;
        let mut events = Vec::new();
        if state.status.readiness == Readiness::Ready {
            events.extend(set_readiness(&mut state.status, Readiness::Stale));
        }
        events.push(RepositoryEvent::EnvironmentStale);
        self.publish(state, events);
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
            Some(held) if Arc::ptr_eq(held, feature) => {}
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
            log::warn!("skipped an invalid feature: {error}");
            None
        }
    };
    Some(features.as_array()?.iter().filter_map(decode).collect())
}
