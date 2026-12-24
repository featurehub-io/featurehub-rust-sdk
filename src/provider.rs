//! The OpenFeature provider.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use open_feature::provider::{FeatureProvider, ProviderMetadata, ProviderStatus, ResolutionDetails};
use open_feature::{EvaluationContext, EvaluationError, EvaluationErrorCode, EvaluationResult, StructValue};
use tokio::sync::{broadcast, watch};
use tokio::time::{timeout_at, Instant};

use crate::config::{Config, FeatureHubProviderBuilder};
use crate::context::{header_of, FeatureContext};
use crate::repository::{
    FeatureRepository, Features, Readiness, RepositoryEvent, RepositorySubscription, Status,
};
use crate::resolution::{evaluate, failure, resolve, Kind, PROVIDER_FATAL};
use crate::snapshot::{context_of_query, plain, FeatureSnapshot, Form, SnapshotError, SnapshotResponse};
use crate::store::StoreTarget;
use crate::usage;

/// How many events a slow receiver can fall behind by.
const EVENT_CAPACITY: usize = 256;

/// OpenFeature's provider events. OpenFeature's Rust SDK does not deliver them, so the provider does.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProviderEvent {
    /// The provider has features.
    Ready,
    /// The provider did not get features in time, or was rejected.
    Error {
        /// Whether it was rejected, and so will never have any.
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
        if status.has_features && !emitted.ready && !emitted.fatal {
            emitted.ready = true;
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
    /// Whether the provider is closed, which ends what is waiting.
    closed: watch::Sender<bool>,
    /// The one user of a source that is sent the context, once it is known: their key, or none if they have none.
    user: Mutex<Option<Option<String>>>,
    /// Held by the resolution that is changing the context, or waiting for its features.
    turn: tokio::sync::Mutex<()>,
    /// How many times the transport has finished asking for a context's features, whether or not it got them.
    answered: Arc<AtomicU64>,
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
        for store in &self.config.stores {
            store.close();
        }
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
        let subscription = config.repository.subscribe(move |event| {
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
            closed: watch::Sender::new(false),
            user: Mutex::default(),
            turn: tokio::sync::Mutex::default(),
            answered: Arc::default(),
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

    /// Closes the connection and the stores. The provider cannot be used again.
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
            self.unless_closed(self.await_context(&context, self.deadline(), true)).await??;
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
        if *user.get_or_insert_with(|| context.user()) == context.user() {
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
        let Config { repository, transport, stores, .. } = &self.0.config;
        if !self.0.started.swap(true, Ordering::SeqCst) {
            if self.0.config.sends_context {
                match FeatureContext::from_open_feature(context) {
                    // with no key, it is not known yet whose it is
                    Ok(context) => match context.user().map_or(Ok(()), |_| self.check_user(&context)) {
                        Ok(()) => {
                            let wire = context.wire();
                            repository.start_context(&header_of(&wire), wire);
                        }
                        Err(_) => log::error!(
                            "the global evaluation context is not used: this provider already has another user"
                        ),
                    },
                    Err(error) => log::warn!("the global evaluation context is not used: {error}"),
                }
            }
            let target = StoreTarget {
                repository: repository.clone(),
                host: self.0.config.host.clone(),
                api_key: self.0.config.api_key.clone(),
                features_url: self.0.config.features_url.clone(),
                sends_context: self.0.config.sends_context,
            };
            for store in stores {
                match timeout_at(deadline, store.attach(target.clone())).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => log::error!("could not attach a feature store: {error}"),
                    Err(_) => log::error!("a feature store did not attach in time"),
                }
            }
            if let (Some(transport), false) = (transport, self.is_closed()) {
                let transport = transport.clone();
                tokio::spawn(async move { transport.start().await }); // it may wait for the first features
            }
        }

        let mut status = repository.watch();
        let settled = |status: &Status| {
            matches!(status.readiness, Readiness::Ready | Readiness::Failed)
                || (status.has_features && status.stopped())
        };
        let in_time = timeout_at(deadline, status.wait_for(settled)).await.is_ok();
        let mut emitted = self.0.events.emitted();
        if emitted.closed {
            return;
        }
        emitted.initialised = true;
        if !in_time {
            let message =
                format!("FeatureHub did not become ready within {:?}", self.0.config.wait_for_ready);
            log::error!("{message}");
            self.0.events.send(ProviderEvent::Error { fatal: false, message });
        }
        let status = repository.status();
        self.0.events.follow(&mut emitted, status);
        drop(emitted);
        // one that was only not ready in time can still become ready
        if status.readiness == Readiness::Failed {
            for store in stores {
                store.close();
            }
        }
    }

    /// Makes sure the features held are the context's, for a source that evaluates them for one context at a time
    /// (`single_context`), and gives them.
    ///
    /// Resolutions take turns: one for another context starts a change, and it and those behind it wait.
    ///
    /// With `ask_again`, the source is asked again if its request failed, other than while this waited for its turn:
    /// callers at the same time share one request. A store's features do until it answers.
    async fn await_context(
        &self,
        context: &FeatureContext,
        deadline: Instant,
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
                let (transport, answered) = (transport.clone(), self.0.answered.clone());
                // it carries on if this resolution stops waiting
                tokio::spawn(async move {
                    transport.context_changed().await;
                    answered.fetch_add(1, Ordering::SeqCst);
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
        let answered = self.0.answered.load(Ordering::SeqCst);
        let _turn = timeout_at(deadline, self.0.turn.lock()).await.map_err(|_| late())?;
        let changed = repository.change_context(&header, wire);
        if changed || (ask_again && self.0.answered.load(Ordering::SeqCst) == answered) {
            ask_source();
        }

        let mut status = repository.watch();
        loop {
            // before looking, so that a change after it is seen
            let stopped = status.borrow_and_update().stopped();
            if let Some(features) = repository.view_for(&header) {
                return Ok(features);
            }
            if stopped {
                return Err(not_ready(
                    "FeatureHub has stopped sending features, so this context's cannot be fetched",
                ));
            }
            if !matches!(timeout_at(deadline, status.changed()).await, Ok(Ok(()))) {
                return Err(late());
            }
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
        if let Some(transport) = transport {
            let _ = self.unless_closed(timeout_at(deadline, transport.refresh_if_stale())).await?;
        }

        let status = repository.status();
        if !status.has_features {
            return Err(if status.readiness == Readiness::Failed {
                let code = EvaluationErrorCode::General(PROVIDER_FATAL.into());
                failure(code, "FeatureHub rejected the connection: check the API key")
            } else {
                failure(EvaluationErrorCode::ProviderNotReady, "no features have arrived yet")
            });
        }
        let context = context?;
        let features = if *sends_context {
            self.unless_closed(self.await_context(&context, deadline, false)).await??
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

fn shut_down() -> EvaluationError {
    failure(EvaluationErrorCode::ProviderNotReady, "the FeatureHub provider has been closed")
}

#[async_trait]
impl FeatureProvider for FeatureHubProvider {
    async fn initialize(&mut self, context: &EvaluationContext) {
        let _ = self.unless_closed(self.connect(context)).await; // closing it is no failure
    }

    fn status(&self) -> ProviderStatus {
        if self.is_closed() || !self.0.events.emitted().initialised {
            return ProviderStatus::NotReady;
        }
        let status = self.repository().status();
        if !status.has_features {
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
