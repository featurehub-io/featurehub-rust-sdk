//! The OpenFeature provider.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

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

/// One wait for a context's features, which the resolutions for that context share (`own_wait`). Each of them also queues
/// for the turn, and the first to have it asks for the features.
struct Wait {
    header: String,
    progress: watch::Sender<Progress>,
}

#[derive(Clone)]
enum Progress {
    /// Its turn has not come.
    Queued,
    /// The features have been asked for, and are waited for until then.
    Asked(Instant),
    /// With the features, or why there are none.
    Ended(EvaluationResult<Features>),
}

impl Wait {
    fn has_ended(&self) -> bool {
        matches!(*self.progress.borrow(), Progress::Ended(_))
    }
}

/// How a call waits for a context's features.
enum Waiting {
    /// Initialisation's: until the deadline at the latest, its turn included, and unless more changes than this have been
    /// asked for when its turn comes, as those are newer.
    Until { deadline: Instant, changes: u64 },
    /// A resolution's: for as long as the wait it shares, which may be known.
    Shared {
        wait: Option<Arc<Wait>>,
        /// Whether its context was the one there was when it began. If so it changes nothing: once another has taken over
        /// it is overtaken. Until then, if nothing has asked for its features, it waits until the deadline.
        was_current: bool,
        deadline: Instant,
    },
    /// The application's own change: like a resolution's, but the source is asked again if its request failed.
    Change,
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
    /// The waits for a context's features that are queued for their turn, or have it, in order.
    waits: Mutex<Vec<Weak<Wait>>>,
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
            close_one("a feature store", || store.close());
        }
    }

    fn add(attached: &Mutex<Self>, store: &Arc<dyn FeatureStore>) {
        let mut attached = attached.lock().unwrap_or_else(PoisonError::into_inner);
        if attached.closed {
            drop(attached);
            close_one("a feature store", || store.close());
        } else {
            attached.stores.push(store.clone());
        }
    }
}

/// Closes something of the application's: if it panics, the rest are still closed (`closing`).
fn close_one(what: &str, close: impl FnOnce()) {
    if catch_unwind(AssertUnwindSafe(close)).is_err() {
        log::error!("{what} panicked as it was closed");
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
            close_one("the connection", || transport.close());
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
            waits: Mutex::default(),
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
            self.unless_closed(self.await_context(&context, Waiting::Change, true)).await??;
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
            () = ends(&mut closed) => Err(shut_down()),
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
        // one asked for after this, by a listener while the connection is made, say, is newer (`changed_by_a_listener`)
        let changes = self.0.changes.load(Ordering::SeqCst);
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
                        Err(_) => late_change = true,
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

        if let Some(context) = context.filter(|_| late_change) {
            // what is below says whether they came
            let _ = self.await_context(&context, Waiting::Until { deadline, changes }, ended).await;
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
                () = ends(&mut closed) => {}
                () = starting => {}
            }
        })
    }

    fn waits(&self) -> MutexGuard<'_, Vec<Weak<Wait>>> {
        self.0.waits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last wait for this context that has not ended, if there is one.
    fn wait_under_way(&self, header: &str) -> Option<Arc<Wait>> {
        let waits = self.waits();
        waits.iter().rev().filter_map(Weak::upgrade).find(|wait| wait.header == header && !wait.has_ended())
    }

    /// Whether no other context is queued after this one.
    fn is_last(&self, header: &str) -> bool {
        let waits = self.waits();
        let last = waits.iter().rev().filter_map(Weak::upgrade).find(|wait| !wait.has_ended());
        last.is_none_or(|last| last.header == header)
    }

    /// The wait to share, or a new one at the end of the queue. With `is_last`, only the last in the queue is shared: a
    /// change that is made after another one is asked for after it.
    fn join_wait(&self, header: &str, is_last: bool) -> Arc<Wait> {
        let mut waits = self.waits();
        waits.retain(|wait| wait.upgrade().is_some_and(|wait| !wait.has_ended()));
        let mut queued = waits.iter().rev().filter_map(Weak::upgrade);
        let shared = match is_last {
            true => queued.next().filter(|wait| wait.header == header),
            false => queued.find(|wait| wait.header == header),
        };
        shared.unwrap_or_else(|| {
            let wait =
                Arc::new(Wait { header: header.to_owned(), progress: watch::Sender::new(Progress::Queued) });
            waits.push(Arc::downgrade(&wait));
            wait
        })
    }

    /// Makes sure the features held are the context's, for a source that evaluates them for one context at a time
    /// (`single_context`), and gives them.
    ///
    /// Contexts take turns: a call for another one starts a change, and it and those behind it wait. Each has its whole
    /// wait from when it is asked for, so that one that never answers does not use up the next one's.
    ///
    /// With `ask_again`, the source is asked again if its request failed, other than while this waited for its turn:
    /// callers at the same time share one request. A store's features do until it answers.
    async fn await_context(
        &self,
        context: &FeatureContext,
        waiting: Waiting,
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
        let is_change = matches!(waiting, Waiting::Change);
        if is_change {
            self.0.changes.fetch_add(1, Ordering::SeqCst);
        }
        // with another context queued, a change to the one there is now has to come after it
        if let Some(features) = repository.view_for(&header).filter(|_| !is_change || self.is_last(&header)) {
            if ask_again && !repository.status().fetched {
                ask_source();
            }
            return Ok(features);
        }

        let is_current = || repository.context().header == header;
        let mut answers = self.0.answered.subscribe();
        let answered = *answers.borrow();
        let (wait, was_current, deadline) = match waiting {
            Waiting::Until { deadline, changes } => {
                let _turn = timeout_at(deadline, self.0.turn.lock()).await.map_err(|_| late())?;
                // with the turn, so that nothing newer can come between this and the change (`threads`)
                if self.0.changes.load(Ordering::SeqCst) != changes {
                    return Err(overtaken());
                }
                let changed = repository.change_context(&header, wire);
                if changed || (ask_again && *answers.borrow() == answered) {
                    ask_source();
                }
                return self.arrival(&header, deadline, &mut answers).await;
            }
            Waiting::Shared { wait, was_current, deadline } => {
                if !was_current {
                    self.0.changes.fetch_add(1, Ordering::SeqCst);
                }
                (wait.unwrap_or_else(|| self.join_wait(&header, false)), was_current, deadline)
            }
            Waiting::Change => (self.join_wait(&header, true), is_current(), self.deadline()),
        };

        // one for the context there is already, which initialisation can have the turn for, has nothing to wait for first
        let mut own = was_current.then_some(deadline);
        let mut status = repository.watch();
        let mut progress = wait.progress.subscribe();
        let mut turn = pin!(self.0.turn.lock());
        let _turn = loop {
            status.borrow_and_update();
            let until = match &*progress.borrow_and_update() {
                Progress::Ended(result) => return result.clone(),
                Progress::Asked(until) => Some(*until),
                Progress::Queued => own,
            };
            // looked for after that, as the context is this one's before its features have been asked for
            let begun = matches!(*progress.borrow(), Progress::Asked(_)) || (was_current && !is_change);
            if begun && !is_current() {
                // it ends before another context takes over
                return match &*progress.borrow() {
                    Progress::Ended(result) => result.clone(),
                    _ => Err(overtaken()),
                };
            }
            tokio::select! {
                biased;
                turn = &mut turn => break turn,
                // the one that asked ends its own wait
                () = sleep_until(until.unwrap_or_else(Instant::now)), if until.is_some() => {
                    if until != own || is_current() {
                        return Err(late());
                    }
                    own = None; // another context has taken over, and this one's turn is after it
                }
                _ = progress.changed() => {}
                _ = status.changed() => {}
            }
        };
        let progress = wait.progress.borrow().clone();
        let deadline = match progress {
            Progress::Ended(result) => return result,
            // the one that asked was given up by the application
            Progress::Asked(until) if is_current() => until,
            Progress::Asked(_) => return Err(overtaken()),
            // initialisation had asked for it, and then another took over
            Progress::Queued if was_current && !is_change && !is_current() => return Err(overtaken()),
            Progress::Queued => {
                let changed = repository.change_context(&header, wire);
                let deadline = own.filter(|_| !changed).unwrap_or_else(|| self.deadline());
                wait.progress.send_replace(Progress::Asked(deadline));
                if changed || (ask_again && *answers.borrow() == answered) {
                    ask_source();
                }
                deadline
            }
        };
        let result = self.arrival(&header, deadline, &mut answers).await;
        wait.progress.send_replace(Progress::Ended(result.clone())); // before the next one's turn
        result
    }

    /// Waits for the features of the context that has been asked for. The caller has the turn.
    async fn arrival(
        &self,
        header: &str,
        deadline: Instant,
        answers: &mut watch::Receiver<u64>,
    ) -> EvaluationResult<Features> {
        let repository = self.repository();
        let polling = self.0.config.polling.as_deref();
        let mut status = repository.watch();
        let arrive = async {
            loop {
                // before looking for the features, so that a change after it is seen
                let stopped = status.borrow_and_update().stopped();
                let all_answered = *answers.borrow_and_update() == self.0.asked.load(Ordering::SeqCst);
                if let Some(features) = repository.view_for(header) {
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

    /// Ends when the context is no longer the one with this header. Without one, it never ends.
    async fn replaced(&self, header: Option<&str>) {
        let Some(header) = header else { return std::future::pending().await };
        let mut status = self.repository().watch();
        while self.repository().context().header == header {
            let _ = status.changed().await;
        }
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
        let header = match &context {
            Ok(context) if *sends_context => Some(header_of(&context.wire())),
            _ => None,
        };
        // the features there were for the context to begin with, and the wait for them. Before the wait is over they are
        // looked for, and after it they are held, so neither is missed
        let mut wait = header.as_deref().and_then(|header| self.wait_under_way(header));
        let (current, held) = match &header {
            Some(header) => repository.current_view_for(header),
            None => (true, None),
        };
        let changing = may_ask && !current;
        if let (Some(header), true, None, None) = (&header, current, &wait, &held) {
            wait = self.wait_under_way(header);
        }
        // a change of context is a request already: one for the context before it would be wasted
        if let (Some(transport), true, false) = (transport, may_ask, changing) {
            let refresh = async {
                tokio::select! {
                    _ = timeout_at(deadline, transport.refresh_if_stale()) => {}
                    () = self.replaced(header.as_deref()) => {} // it is overtaken: the poll is not for its context
                }
            };
            self.unless_closed(refresh).await?;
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
        let features = if let Some(header) = header {
            let awaited = match held {
                // those the poll brought, or, if a newer context has taken over meanwhile, this one's own (`overtaken`)
                Some(held) => Ok(repository.view_for(&header).unwrap_or(held)),
                None => {
                    let waiting = Waiting::Shared { wait, was_current: current, deadline };
                    self.unless_closed(self.await_context(&context, waiting, false)).await?
                }
            };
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

fn not_ready(message: &str) -> EvaluationError {
    failure(EvaluationErrorCode::ProviderNotReady, message)
}

fn late() -> EvaluationError {
    not_ready("the features for this evaluation context have not arrived")
}

fn overtaken() -> EvaluationError {
    not_ready("the evaluation context was changed again before this one's features could be read")
}

fn shut_down() -> EvaluationError {
    failure(EvaluationErrorCode::ProviderNotReady, SHUT_DOWN)
}

/// Waits until the provider is closed. What `wait_for` gives holds a lock, which must go before the future that loses to
/// this is dropped: that can hold something of the application's, which may use the provider as it goes (`no_locks`).
async fn ends(closed: &mut watch::Receiver<bool>) {
    let _ = closed.wait_for(|closed| *closed).await.map(|closed| *closed);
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
