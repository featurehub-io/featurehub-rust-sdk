//! The OpenFeature provider.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use open_feature::provider::{FeatureProvider, ProviderMetadata, ProviderStatus, ResolutionDetails};
use open_feature::{EvaluationContext, EvaluationError, EvaluationErrorCode, EvaluationResult, StructValue};
use tokio::sync::{broadcast, watch};
use tokio::time::{sleep_until, timeout_at, Instant};

use crate::config::{Config, FeatureHubProviderBuilder};
use crate::context::{header_of, FeatureContext};
use crate::repository::{
    FeatureRepository, Features, Readiness, RepositoryEvent, RepositorySubscription, Status,
};
use crate::resolution::{evaluate, failure, resolve, Kind, PROVIDER_FATAL};
use crate::snapshot::{context_of_query, plain, FeatureSnapshot, Form, SnapshotError, SnapshotResponse};
use crate::store::{FeatureStore, StoreTarget};
use crate::transport::polling::PollingTransport;
use crate::transport::Transport;
use crate::usage;

/// How many events a slow receiver can fall behind by.
const EVENT_CAPACITY: usize = 256;

/// OpenFeature's provider events. OpenFeature's Rust SDK does not deliver them, so the provider does.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProviderEvent {
    /// The provider has features.
    Ready,
    /// The provider did not get features in time, its only request failed, or it was rejected.
    Error {
        /// Whether it never will, as it was rejected, or was closed before it was initialised.
        fatal: bool,
        /// What went wrong.
        message: String,
    },
    /// No more updates will arrive. Flags still resolve, from the last features.
    Stale,
    /// Features were added, removed or changed. A value that is only different because it is for another evaluation
    /// context is not a change.
    ConfigurationChanged {
        /// Their keys.
        flags_changed: Vec<String>,
    },
}

/// Turns what happens to the repository into provider events, each at most once and in order.
struct Events {
    sender: broadcast::Sender<ProviderEvent>,
    emitted: Mutex<Emitted>,
}

#[derive(Default)]
struct Emitted {
    /// Initialisation has finished, one way or another: nothing is emitted before.
    initialised: bool,
    ready: bool,
    stale: bool,
    fatal: bool,
    /// The provider is closed: nothing is emitted after.
    closed: bool,
    /// The last initialisation was refused: the provider was closed, or it was for another user.
    refused: bool,
}

impl Events {
    fn emitted(&self) -> MutexGuard<'_, Emitted> {
        self.emitted.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn send(&self, event: ProviderEvent) {
        let _ = self.sender.send(event); // there may be no receivers
    }

    /// Emits what the repository's status calls for and has not been emitted.
    fn follow(&self, emitted: &mut Emitted, status: Status) {
        if !emitted.initialised {
            return;
        }
        // features held for an earlier context do not make it ready
        if status.has_features && !status.awaiting_context && !emitted.ready && !emitted.fatal {
            emitted.ready = true;
            emitted.refused = false;
            self.send(ProviderEvent::Ready);
        }
        if emitted.ready && status.stopped() && !emitted.stale {
            emitted.stale = true;
            self.send(ProviderEvent::Stale);
        }
        if status.readiness == Readiness::Failed && !emitted.ready && !emitted.fatal {
            emitted.fatal = true;
            let message = "the connection was rejected: check the API key".to_owned();
            self.send(ProviderEvent::Error { fatal: true, message });
        }
    }

    fn on_repository_event(&self, event: &RepositoryEvent, status: Status) {
        let mut emitted = self.emitted();
        if emitted.closed {
            return;
        }
        match event {
            RepositoryEvent::FeaturesChanged { updated, .. } if emitted.ready && !updated.is_empty() => {
                self.send(ProviderEvent::ConfigurationChanged { flags_changed: updated.clone() });
            }
            _ => self.follow(&mut emitted, status),
        }
    }
}

struct Inner {
    config: Config,
    metadata: ProviderMetadata,
    events: Arc<Events>,
    _subscription: RepositorySubscription,
    started: AtomicBool,
    /// Whether the context the provider is initialised with is known: a source that is sent it is asked nothing before.
    context_known: AtomicBool,
    /// Whether the provider is closed, which ends what is waiting.
    closed: watch::Sender<bool>,
    /// The one user of a source that is sent the context, once it is known: their key, or none if they have none.
    user: Mutex<Option<Option<String>>>,
    /// Held by the resolution that is changing the context, or waiting for its features.
    turn: tokio::sync::Mutex<()>,
    /// When the wait for the last change of context ends.
    asked_until: Mutex<Option<Instant>>,
    /// How many changes of context have been asked for, whether or not their turn has come.
    changes: AtomicU64,
    /// How many times the transport has been asked for a context's features.
    asked: AtomicU64,
    /// How many times it has finished asking for them, whether or not it got them.
    answered: Arc<watch::Sender<u64>>,
    attached: Arc<Mutex<Attached>>,
}

/// The stores that attached, and so are the provider's to close.
#[derive(Default)]
struct Attached {
    stores: Vec<Arc<dyn FeatureStore>>,
    closed: bool,
}

impl Attached {
    /// Closes them, and any that attaches later.
    fn close(attached: &Mutex<Self>) {
        let stores = {
            let mut attached = attached.lock().unwrap_or_else(PoisonError::into_inner);
            attached.closed = true;
            std::mem::take(&mut attached.stores)
        };
        for store in stores {
            store.close();
        }
    }

    fn add(attached: &Mutex<Self>, store: &Arc<dyn FeatureStore>) {
        let mut attached = attached.lock().unwrap_or_else(PoisonError::into_inner);
        if attached.closed {
            drop(attached);
            store.close();
        } else {
            attached.stores.push(store.clone());
        }
    }
}

/// Marks the provider as initialised when the wait for it ends, also if the application stopped waiting: features can
/// still arrive.
struct Initialising<'p>(&'p FeatureHubProvider);

impl Drop for Initialising<'_> {
    fn drop(&mut self) {
        let mut emitted = self.0 .0.events.emitted();
        if !emitted.closed {
            emitted.initialised = true;
            self.0 .0.events.follow(&mut emitted, self.0.repository().status());
        }
    }
}

impl Inner {
    fn close(&self) {
        if self.closed.send_replace(true) {
            return;
        }
        self.events.emitted().closed = true;
        if let Some(transport) = &self.config.transport {
            transport.close();
        }
        Attached::close(&self.attached);
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.close();
    }
}

/// The FeatureHub provider for [OpenFeature](https://openfeature.dev).
///
/// Clones share one connection: give one to OpenFeature, and keep another for what OpenFeature's Rust SDK has no API
/// for, such as [`events`](Self::events), [`track`](Self::track) and [`close`](Self::close). The connection closes when
/// the last is dropped.
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use featurehub_openfeature::FeatureHubProvider;
/// use open_feature::{EvaluationContext, OpenFeature};
///
/// let provider = FeatureHubProvider::builder()
///     .host("https://edge.example.com")
///     .api_key("default/environment/key*secret")
///     .build()?;
///
/// let mut api = OpenFeature::singleton_mut().await;
/// api.set_provider(provider.clone()).await; // connects, and waits for the first features
///
/// let client = api.create_client();
/// let user = EvaluationContext::default().with_targeting_key("user-1").with_custom_field("country", "new_zealand");
/// let dark = client.get_bool_value("dark-mode", Some(&user), None).await.unwrap_or(false);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct FeatureHubProvider(Arc<Inner>);

impl FeatureHubProvider {
    /// Configures a provider.
    pub fn builder() -> FeatureHubProviderBuilder {
        FeatureHubProviderBuilder::default()
    }

    pub(crate) fn new(config: Config) -> Self {
        let events =
            Arc::new(Events { sender: broadcast::Sender::new(EVENT_CAPACITY), emitted: Mutex::default() });
        let (listener, repository) = (events.clone(), Arc::downgrade(&config.repository));
        let subscription = config.repository.subscribe_own(move |event| {
            if let Some(repository) = repository.upgrade() {
                listener.on_repository_event(event, repository.status());
            }
        });
        Self(Arc::new(Inner {
            config,
            metadata: ProviderMetadata::new("FeatureHub"),
            events,
            _subscription: subscription,
            started: AtomicBool::new(false),
            context_known: AtomicBool::new(false),
            closed: watch::Sender::new(false),
            user: Mutex::default(),
            turn: tokio::sync::Mutex::default(),
            asked_until: Mutex::default(),
            changes: AtomicU64::new(0),
            asked: AtomicU64::new(0),
            answered: Arc::new(watch::Sender::new(0)),
            attached: Arc::default(),
        }))
    }

    /// The features held, and the state of the connection.
    pub fn repository(&self) -> &Arc<FeatureRepository> {
        &self.0.config.repository
    }

    /// The provider's events from now on. Call it before giving the provider to OpenFeature to receive them all.
    pub fn events(&self) -> broadcast::Receiver<ProviderEvent> {
        self.0.events.sender.subscribe()
    }

    /// Closes the connection and the stores. The provider cannot be used again, nor initialised: create a new one.
    ///
    /// OpenFeature's Rust SDK does not shut a provider down: it only drops it.
    pub fn close(&self) {
        self.0.close();
    }

    /// Records an event that is not a flag evaluation, such as a purchase, with the
    /// [usage plugins](FeatureHubProviderBuilder::usage_plugin). It never fails, and nothing is sent to FeatureHub.
    ///
    /// This is OpenFeature's tracking API, which its Rust SDK does not have yet.
    pub fn track(&self, event_name: &str, context: &EvaluationContext, details: &StructValue) {
        if self.0.events.emitted().initialised && !self.is_closed() {
            usage::track(&self.0.config.usage_plugins, event_name, context, details);
        }
    }

    /// Fetches the features again when the user's own attributes have changed, with a server-evaluated API key, and
    /// waits until they arrive.
    ///
    /// Such a key is for one user, one provider and one context, never more. A context with another targeting key, or
    /// with none if the user has one, is refused with `InvalidContext`: for another user, [close](Self::close) the
    /// provider and create a new one. A server that handles many users needs a client-evaluated key, with a context for
    /// each call.
    ///
    /// Resolving a flag with the changed context does this by itself. Unlike that, this asks FeatureHub again if an
    /// earlier request for the same context failed. Where strategies are evaluated in this process there is nothing to
    /// do.
    pub async fn set_context(&self, context: &EvaluationContext) -> EvaluationResult<()> {
        let context = FeatureContext::from_open_feature(context)
            .map_err(|error| failure(EvaluationErrorCode::InvalidContext, error.to_string()))?;
        if self.is_closed() {
            return Err(shut_down());
        }
        if self.0.config.sends_context {
            self.check_user(&context)?;
            self.unless_closed(self.await_context(&context, self.deadline(), true, true)).await??;
        }
        Ok(())
    }

    /// The features for one of your own clients to use, evaluated for its context.
    ///
    /// With no context (or an empty one), `include_strategies` chooses between the features evaluated as for a user
    /// nothing is known about, and the features with their strategies, for a client that evaluates them itself, such
    /// as this provider with a [`features_url`](FeatureHubProviderBuilder::features_url). Such a client sends no
    /// context, so without the strategies it would get every feature's default value. Strategies show every rule and
    /// value: include them only for clients you trust.
    ///
    /// Value interceptors are not applied.
    pub fn feature_snapshot(
        &self,
        context: Option<&EvaluationContext>,
        include_strategies: bool,
    ) -> Result<FeatureSnapshot, SnapshotError> {
        let context = match context {
            Some(context) => {
                FeatureContext::from_open_feature(context).map_err(SnapshotError::InvalidContext)?
            }
            None => FeatureContext::default(),
        };
        let features = self.features_to_serve().ok_or(SnapshotError::NotReady)?;
        Ok(Form::new(&context, include_strategies).snapshot(&features))
    }

    /// Answers a `GET /features` request from one of your own clients: a FeatureHub SDK with your server as its
    /// features URL.
    ///
    /// The context is the query string. See [`feature_snapshot`](Self::feature_snapshot) for `include_strategies`.
    pub fn serve_snapshot(
        &self,
        query: Option<&str>,
        if_none_match: Option<&str>,
        include_strategies: bool,
    ) -> SnapshotResponse {
        match self.features_to_serve() {
            Some(features) => {
                let context = context_of_query(query.unwrap_or_default());
                Form::new(&context, include_strategies).respond(&features, if_none_match)
            }
            None => plain(503, &SnapshotError::NotReady.to_string()),
        }
    }

    fn features_to_serve(&self) -> Option<Features> {
        if self.0.config.sends_context {
            log::error!(
                "features evaluated for this server's own context cannot be served to others: \
                 use a client-evaluated API key (one containing *)"
            );
            return None;
        }
        let repository = self.repository();
        repository.status().has_features.then(|| repository.view())
    }

    #[cfg(test)]
    pub(crate) fn transport(&self) -> Option<Arc<dyn crate::transport::Transport>> {
        self.0.config.transport.clone()
    }

    fn is_closed(&self) -> bool {
        *self.0.closed.borrow()
    }

    /// What `waiting` comes to, or an error as soon as the provider is closed.
    async fn unless_closed<T>(&self, waiting: impl Future<Output = T> + Send) -> EvaluationResult<T> {
        let mut closed = self.0.closed.subscribe();
        tokio::select! {
            biased; // one that was already closed waits for nothing
            _ = closed.wait_for(|closed| *closed) => Err(shut_down()),
            result = waiting => Ok(result),
        }
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.0.config.wait_for_ready
    }

    /// A source that is sent the context is for one user (`one_user`): the first there is. Anybody else is refused.
    fn check_user(&self, context: &FeatureContext) -> EvaluationResult<()> {
        let mut user = self.0.user.lock().unwrap_or_else(PoisonError::into_inner);
        if user.is_none() {
            *user = Some(context.user());
            if !self.0.started.load(Ordering::SeqCst) {
                // under the lock, so that where the user is known, the first request is never for nobody
                let wire = context.wire();
                self.repository().start_context(&header_of(&wire), wire);
            }
        }
        if *user == Some(context.user()) {
            return Ok(());
        }
        // neither key is in the message, as it may be logged
        let message = "a provider that sends the evaluation context, as with a server-evaluated API key, is for one \
                       user, and this context is not that user's: close this provider and create a new one for \
                       another user";
        Err(failure(EvaluationErrorCode::InvalidContext, message))
    }

    async fn connect(&self, context: &EvaluationContext) {
        let deadline = self.deadline();
        let Config { repository, polling, sends_context, .. } = &self.0.config;
        let context = sends_context.then(|| FeatureContext::from_open_feature(context)).and_then(|context| {
            context.inspect_err(|error| log::warn!("the global evaluation context is not used: {error}")).ok()
        });
        let named = context.as_ref().is_some_and(|context| context.user().is_some());
        let known = self.0.user.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let nobody_yet = known.is_none();
        // whether an initialisation has ended before, and whether the provider has worked
        let (ended, running) = {
            let emitted = self.0.events.emitted();
            (emitted.initialised, emitted.ready)
        };
        if let Some(context) = &context {
            // with no key, it is not known yet whose it is, or it is OpenFeature's global one: that is accepted, other
            // than after a failure (`one_user_enforced.afterwards.no_user_key`, `already_running`)
            if named || (!nobody_yet && ended && !running) {
                if let Err(error) = self.check_user(context) {
                    return self.refuse_initialisation(false, error.message.unwrap_or_default());
                }
            }
        }
        self.accept_initialisation();
        let _initialising = Initialising(self);
        let asks_again = polling.as_ref().filter(|polling| ended && polling.asks_once());
        if running && !(named && nobody_yet) {
            // a store's features can have made it ready, though its one request failed. With a key that sends no context
            // there is no other way to ask (`context_changed.initialised_again`)
            if let Some(polling) = asks_again.filter(|_| !sends_context && !repository.status().fetched) {
                polling.start().await;
            }
            return;
        }
        // an anonymous user has no key to give, but attributes are their new ones (`known_before_initialisation`)
        let own = named || (known == Some(None) && context.as_ref().is_some_and(|c| !c.wire().is_empty()));
        let given = context.as_ref().filter(|_| own).map(|context| header_of(&context.wire()));
        let mut late_change = false;
        let mut changes = None; // how many had been asked for when the late one was
        if !self.0.started.swap(true, Ordering::SeqCst) {
            if let Some(context) = &context {
                let wire = context.wire();
                let header = header_of(&wire);
                if !own {
                    let user = self.0.user.lock().unwrap_or_else(PoisonError::into_inner);
                    if user.is_none() {
                        repository.start_context(&header, wire);
                    }
                } else if !nobody_yet {
                    // any features held are for the context the user had before. A change on its way comes first: it
                    // may be waiting for the connection
                    match self.0.turn.try_lock() {
                        Ok(_turn) => _ = repository.change_context(&header, wire),
                        Err(_) => {
                            late_change = true;
                            changes = Some(self.0.changes.load(Ordering::SeqCst));
                        }
                    }
                }
            }
            self.0.context_known.store(true, Ordering::SeqCst);
            if let Err(error) = self.start(deadline).await {
                if error.is_panic() {
                    std::panic::resume_unwind(error.into_panic()); // a store's own, which the application is to see
                }
            }
        } else if own {
            late_change = true;
        } else if let Some(polling) = asks_again {
            if !repository.status().fetched {
                polling.start().await;
            }
        }

        // one asked for while the connection was being made, by a listener say, is newer (`changed_by_a_listener`)
        late_change &= changes.is_none_or(|changes| changes == self.0.changes.load(Ordering::SeqCst));
        if let Some(context) = context.filter(|_| late_change) {
            // what is below says whether they came
            let _ = self.await_context(&context, deadline, false, ended).await;
        }

        let mut status = repository.watch();
        let settled = |status: &Status| {
            matches!(status.readiness, Readiness::Ready | Readiness::Failed)
                || (status.has_features && status.stopped())
        };
        let polling = polling.as_deref();
        let late = tokio::select! {
            biased;
            // what it gives holds a lock that the repository waits for: it is dropped before the repository is asked
            in_time = async { timeout_at(deadline, status.wait_for(settled)).await.is_ok() } => match in_time {
                true => {
                    let status = repository.status();
                    let kept = given.is_some_and(|given| repository.view_for(&given).is_none())
                        && status.readiness != Readiness::Failed
                        && status.stopped();
                    kept.then(|| "FeatureHub has stopped sending features, and those held are for another context".into())
                }
                false => {
                    Some(format!("FeatureHub did not become ready within {:?}", self.0.config.wait_for_ready))
                }
            },
            () = give_up(polling) => {
                Some("the request for features failed, and with a poll interval of 0 there is no other".into())
            }
            () = keep_asking(polling) => None, // it never ends
        };
        if let Some(message) = late {
            let mut emitted = self.0.events.emitted();
            if emitted.closed {
                return;
            }
            emitted.initialised = true;
            self.0.events.send(ProviderEvent::Error { fatal: false, message: message.clone() });
            drop(emitted); // the application's logger may use the provider
            log::error!("{message}");
        }
        // one that was only not ready in time can still become ready
        if repository.status().readiness == Readiness::Failed {
            Attached::close(&self.0.attached);
        }
    }

    /// OpenFeature's initialisation has no result to give the error in: it is logged, and is an event.
    fn refuse_initialisation(&self, fatal: bool, message: String) {
        log::error!("{message}");
        let mut emitted = self.0.events.emitted();
        if emitted.closed && !fatal {
            return; // closed meanwhile
        }
        emitted.refused = true;
        self.0.events.send(ProviderEvent::Error { fatal, message });
    }

    /// After one that was refused, what the provider has come to is emitted again.
    fn accept_initialisation(&self) {
        let mut emitted = self.0.events.emitted();
        if emitted.closed || !std::mem::take(&mut emitted.refused) {
            return;
        }
        emitted.fatal = false;
        if emitted.ready {
            self.0.events.send(ProviderEvent::Ready);
            emitted.stale = false;
        }
    }

    /// Attaches the stores, then starts the connection: on a task of its own, so that it carries on if the application
    /// stops waiting for it. It ends if the provider is closed, and does not keep it from being dropped.
    fn start(&self, deadline: Instant) -> tokio::task::JoinHandle<()> {
        let config = &self.0.config;
        let (stores, transport) = (config.stores.clone(), config.transport.clone());
        let polling = config.polling.clone();
        let attached = self.0.attached.clone();
        let mut closed = self.0.closed.subscribe();
        let target = StoreTarget {
            repository: config.repository.clone(),
            host: config.host.clone(),
            api_key: config.api_key.clone(),
            features_url: config.features_url.clone(),
            sends_context: config.sends_context,
        };
        let starting = async move {
            for store in &stores {
                match timeout_at(deadline, store.attach(target.clone())).await {
                    Ok(Ok(())) => Attached::add(&attached, store),
                    Ok(Err(error)) => log::error!("could not attach a feature store: {error}"),
                    Err(_) => log::error!("a feature store did not attach in time"),
                }
            }
            if let Some(polling) = polling {
                polling.start().await; // before anything looks at whether its request failed
            } else if let Some(transport) = transport {
                tokio::spawn(async move { transport.start().await }); // it may wait for the first features
            }
        };
        tokio::spawn(async move {
            tokio::select! {
                biased; // one that was already closed starts nothing
                _ = closed.wait_for(|closed| *closed) => {}
                () = starting => {}
            }
        })
    }

    /// Makes sure the features held are the context's, for a source that evaluates them for one context at a time
    /// (`single_context`), and gives them.
    ///
    /// Resolutions take turns: one for another context starts a change, and it and those behind it wait.
    ///
    /// With `from_request`, a change that had to wait for the one before it has its whole wait from when it is asked for,
    /// and those waiting for the same context share it. Otherwise one that never answers would use up the next one's.
    ///
    /// With `ask_again`, the source is asked again if its request failed, other than while this waited for its turn:
    /// callers at the same time share one request. A store's features do until it answers.
    async fn await_context(
        &self,
        context: &FeatureContext,
        mut deadline: Instant,
        from_request: bool,
        ask_again: bool,
    ) -> EvaluationResult<Features> {
        let repository = self.repository();
        let wire = context.wire();
        let header = header_of(&wire);
        let ask_source = || {
            if self.is_closed() {
                return; // while this waited for its turn
            }
            if let (Some(transport), false) = (&self.0.config.transport, repository.status().stopped()) {
                self.0.asked.fetch_add(1, Ordering::SeqCst);
                let (transport, answered) = (transport.clone(), self.0.answered.clone());
                // it carries on if this resolution stops waiting
                tokio::spawn(async move {
                    transport.context_changed().await;
                    answered.send_modify(|answered| *answered += 1);
                });
            }
        };
        if let Some(features) = repository.view_for(&header) {
            if ask_again && !repository.status().fetched {
                ask_source();
            }
            return Ok(features);
        }

        let not_ready = |message: &str| failure(EvaluationErrorCode::ProviderNotReady, message);
        let late = || not_ready("the features for this evaluation context have not arrived");
        if repository.context().header != header {
            self.0.changes.fetch_add(1, Ordering::SeqCst);
        }
        let mut answers = self.0.answered.subscribe();
        let answered = *answers.borrow();
        let is_current = || repository.context().header == header;
        let shared = || *self.0.asked_until.lock().unwrap_or_else(PoisonError::into_inner);
        let _turn = if from_request {
            let mut status = repository.watch();
            let mut turn = pin!(self.0.turn.lock());
            loop {
                status.borrow_and_update();
                let current = is_current();
                if current {
                    deadline = shared().map_or(deadline, |until| until.max(deadline));
                }
                tokio::select! {
                    biased;
                    turn = &mut turn => break turn,
                    // what has the turn ends its own wait
                    () = sleep_until(deadline), if current => return Err(late()),
                    _ = status.changed() => {}
                }
            }
        } else {
            timeout_at(deadline, self.0.turn.lock()).await.map_err(|_| late())?
        };
        if from_request {
            let mut until = self.0.asked_until.lock().unwrap_or_else(PoisonError::into_inner);
            if !is_current() {
                deadline = self.deadline();
                *until = Some(deadline); // before the change, which those waiting for the same context see
            } else if let Some(until) = *until {
                deadline = deadline.max(until);
            }
        }
        let changed = repository.change_context(&header, wire);
        if changed || (ask_again && *answers.borrow() == answered) {
            ask_source();
        }

        let polling = self.0.config.polling.as_deref();
        let mut status = repository.watch();
        let arrive = async {
            loop {
                // before looking for the features, so that a change after it is seen
                let stopped = status.borrow_and_update().stopped();
                let all_answered = *answers.borrow_and_update() == self.0.asked.load(Ordering::SeqCst);
                if let Some(features) = repository.view_for(&header) {
                    return Ok(features);
                }
                if stopped {
                    return Err(not_ready(
                        "FeatureHub has stopped sending features, so this context's cannot be fetched",
                    ));
                }
                if all_answered && polling.is_some_and(PollingTransport::asks_once) {
                    return Err(not_ready("the request for this evaluation context's features failed"));
                }
                tokio::select! {
                    _ = status.changed() => {}
                    _ = answers.changed() => {}
                }
            }
        };
        tokio::select! {
            biased;
            features = timeout_at(deadline, arrive) => features.unwrap_or_else(|_| Err(late())),
            () = keep_asking(polling) => Err(late()),
        }
    }

    /// Whether [`await_context`](Self::await_context) is going to ask for this context's features.
    fn is_changing(&self, context: &FeatureContext) -> bool {
        self.repository().context().header != header_of(&context.wire())
    }

    async fn resolve<T: Kind>(
        &self,
        key: &str,
        context: &EvaluationContext,
    ) -> EvaluationResult<ResolutionDetails<T>> {
        if self.is_closed() {
            return Err(shut_down());
        }
        let deadline = self.deadline();
        let Config { repository, transport, sends_context, interceptors, .. } = &self.0.config;
        let context = FeatureContext::from_open_feature(context)
            .map_err(|error| failure(EvaluationErrorCode::InvalidContext, error.to_string()));
        if let (true, Ok(context)) = (*sends_context, &context) {
            self.check_user(context)?; // before anything is asked for
        }
        // before then, it would be for nobody (`first_request`)
        let may_ask = !*sends_context || self.0.context_known.load(Ordering::SeqCst);
        let changing = match &context {
            Ok(context) if *sends_context && may_ask => self.is_changing(context),
            _ => false,
        };
        // a change of context is a request already: one for the context before it would be wasted
        if let (Some(transport), true, false) = (transport, may_ask, changing) {
            let _ = self.unless_closed(timeout_at(deadline, transport.refresh_if_stale())).await?;
        }

        let rejected = || {
            let code = EvaluationErrorCode::General(PROVIDER_FATAL.into());
            failure(code, "FeatureHub rejected the connection: check the API key")
        };
        let status = repository.status();
        if !status.has_features {
            if status.readiness == Readiness::Failed {
                return Err(rejected());
            }
            // a changed context's features are asked for and waited for, though there were none for the one before
            if !changing && !(may_ask && status.awaiting_context) {
                return Err(failure(EvaluationErrorCode::ProviderNotReady, "no features have arrived yet"));
            }
        }
        let context = context?;
        let features = if *sends_context {
            let awaited = self.unless_closed(self.await_context(&context, deadline, true, false)).await?;
            awaited.map_err(|error| {
                let status = repository.status();
                if !status.has_features && status.readiness == Readiness::Failed {
                    rejected()
                } else {
                    error
                }
            })?
        } else {
            repository.view()
        };
        // an interceptor is the application's own code
        let evaluation =
            catch_unwind(AssertUnwindSafe(|| evaluate(&features, key, &context, Some(interceptors))));
        match evaluation {
            Ok(evaluation) => resolve(key, evaluation),
            Err(_) => {
                let message = format!("a value interceptor panicked for \"{key}\"");
                Err(failure(EvaluationErrorCode::General("GENERAL".into()), message))
            }
        }
    }
}

const SHUT_DOWN: &str = "the FeatureHub provider has been closed: create a new one";

fn shut_down() -> EvaluationError {
    failure(EvaluationErrorCode::ProviderNotReady, SHUT_DOWN)
}

/// Waits until polling has failed and nothing asks again, if that can be.
async fn give_up(polling: Option<&PollingTransport>) {
    match polling {
        Some(polling) => polling.gives_up().await,
        None => std::future::pending().await,
    }
}

/// While something waits for features, has passive polling ask again for them. It never ends.
async fn keep_asking(polling: Option<&PollingTransport>) {
    match polling {
        Some(polling) => polling.keep_asking().await,
        None => std::future::pending().await,
    }
}

#[async_trait]
impl FeatureProvider for FeatureHubProvider {
    async fn initialize(&mut self, context: &EvaluationContext) {
        if self.is_closed() {
            return self.refuse_initialisation(true, SHUT_DOWN.into());
        }
        let _ = self.unless_closed(self.connect(context)).await; // closing it meanwhile is no failure
    }

    fn status(&self) -> ProviderStatus {
        let (initialised, refused, ready) = {
            let emitted = self.0.events.emitted();
            (emitted.initialised, emitted.refused, emitted.ready)
        };
        if refused {
            return ProviderStatus::Error;
        }
        if self.is_closed() || !initialised {
            return ProviderStatus::NotReady;
        }
        let status = self.repository().status();
        if !status.has_features || (status.awaiting_context && !ready) {
            ProviderStatus::Error
        } else if status.stopped() {
            ProviderStatus::STALE
        } else {
            ProviderStatus::Ready
        }
    }

    fn metadata(&self) -> &ProviderMetadata {
        &self.0.metadata
    }

    async fn resolve_bool_value(
        &self,
        flag_key: &str,
        evaluation_context: &EvaluationContext,
    ) -> EvaluationResult<ResolutionDetails<bool>> {
        self.resolve(flag_key, evaluation_context).await
    }

    async fn resolve_int_value(
        &self,
        flag_key: &str,
        evaluation_context: &EvaluationContext,
    ) -> EvaluationResult<ResolutionDetails<i64>> {
        self.resolve(flag_key, evaluation_context).await
    }

    async fn resolve_float_value(
        &self,
        flag_key: &str,
        evaluation_context: &EvaluationContext,
    ) -> EvaluationResult<ResolutionDetails<f64>> {
        self.resolve(flag_key, evaluation_context).await
    }

    async fn resolve_string_value(
        &self,
        flag_key: &str,
        evaluation_context: &EvaluationContext,
    ) -> EvaluationResult<ResolutionDetails<String>> {
        self.resolve(flag_key, evaluation_context).await
    }

    async fn resolve_struct_value(
        &self,
        flag_key: &str,
        evaluation_context: &EvaluationContext,
    ) -> EvaluationResult<ResolutionDetails<StructValue>> {
        self.resolve(flag_key, evaluation_context).await
    }
}
