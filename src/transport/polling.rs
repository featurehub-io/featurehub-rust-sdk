//! Polling, active and passive (featurehub-protocol.yaml `polling_transport`), shared by FeatureHub Edge and the
//! snapshot client; and polling FeatureHub Edge (`featurehub_edge.polling`).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{HeaderMap, ETAG, IF_NONE_MATCH};
use reqwest::StatusCode;
use serde_json::Value;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::{sleep, sleep_until, timeout, Instant};

use super::edge::{EdgeUrl, CONTEXT_HEADER};
use super::{ConnectMode, Transport, TransportTarget};
use crate::model::FeatureState;
use crate::repository::{decode_features, FeatureRepository, Source, SourceContext};

/// What a request came to.
pub(crate) enum Fetched {
    /// The features were applied. The server may have asked for another interval.
    Features { server_interval: Option<Duration> },
    /// Nothing has changed.
    Unchanged,
    /// The context changed meanwhile, so the answer was dropped.
    Superseded,
    /// The source will answer nothing more.
    Stopped,
}

/// Makes one request, and gives what it brings to the repository.
#[async_trait]
pub(crate) trait Fetch: Send + Sync + 'static {
    async fn fetch(&self, repository: &FeatureRepository, context: &SourceContext)
        -> Result<Fetched, String>;
}

#[derive(Clone, Copy, PartialEq)]
enum Request {
    /// Whatever the age of the features.
    Forced,
    /// Unless the source has sent the current context's features, or a request for them has ended, even in failure,
    /// since there had been this many ([`Schedule::ended`]).
    Context { ended: u64 },
    /// Unless the features are fresh.
    IfStale,
}

struct Schedule {
    interval: Duration,
    /// Until then the features are fresh, or a failure is too recent to try again.
    fresh_until: Option<Instant>,
    stopped: bool,
    closed: bool,
    active_task: Option<AbortHandle>,
    /// How many requests have ended, other than those whose context was replaced, and the last one's epoch.
    ended: (u64, u64),
}

struct Poller {
    repository: Arc<FeatureRepository>,
    fetch: Box<dyn Fetch>,
    passive: bool,
    configured: Duration,
    request_timeout: Option<Duration>,
    schedule: Mutex<Schedule>,
    /// Held while a request is made: there is one at a time.
    in_flight: tokio::sync::Mutex<()>,
    /// The epoch of the context whose request failed, if nothing asks again by itself, as with an interval of 0.
    gave_up: watch::Sender<Option<u64>>,
    /// Whether the transport is closed, which ends the requests made before.
    closed: watch::Sender<bool>,
}

/// Polls with a [`Fetch`].
pub(crate) struct PollingTransport(Arc<Poller>);

impl PollingTransport {
    pub(crate) fn new(target: &TransportTarget, fetch: impl Fetch) -> Self {
        Self(Arc::new(Poller {
            repository: target.repository.clone(),
            fetch: Box::new(fetch),
            passive: target.mode == ConnectMode::PassivePolling,
            configured: target.poll_interval,
            request_timeout: target.request_timeout,
            schedule: Mutex::new(Schedule {
                interval: target.poll_interval,
                fresh_until: None,
                stopped: false,
                closed: false,
                active_task: None,
                ended: (0, 0),
            }),
            in_flight: tokio::sync::Mutex::default(),
            gave_up: watch::Sender::new(None),
            closed: watch::Sender::new(false),
        }))
    }
}

impl Poller {
    fn schedule(&self) -> MutexGuard<'_, Schedule> {
        self.schedule.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_stale(&self) -> bool {
        let schedule = self.schedule();
        !schedule.stopped && schedule.fresh_until.is_none_or(|until| Instant::now() >= until)
    }

    async fn request(&self, kind: Request) {
        let mut closed = self.closed.subscribe();
        tokio::select! {
            biased; // one that was already closed makes no request
            _ = closed.wait_for(|closed| *closed) => {}
            () = self.request_once(kind) => {}
        }
    }

    async fn request_once(&self, kind: Request) {
        let in_flight = self.in_flight.lock().await;
        let status = self.repository.status();
        let unneeded = match kind {
            Request::Forced => false,
            Request::Context { ended } => {
                let (count, epoch) = self.schedule().ended;
                status.fetched || (count != ended && epoch == status.epoch)
            }
            Request::IfStale => !self.is_stale(),
        };
        if status.stopped() {
            self.schedule().stopped = true;
        }
        if unneeded || self.schedule().stopped {
            return;
        }

        self.gave_up.send_replace(None);
        let started = Instant::now();
        let context = self.repository.context();
        let mut status = self.repository.watch();
        let fetch = async {
            let fetch = self.fetch.fetch(&self.repository, &context);
            match self.request_timeout {
                Some(limit) => {
                    timeout(limit, fetch).await.unwrap_or_else(|_| Err(format!("no answer within {limit:?}")))
                }
                None => fetch.await,
            }
        };
        let result = tokio::select! {
            result = fetch => result,
            // the answer would be dropped, so the next context need not wait for it
            _ = status.wait_for(|status| status.epoch != context.epoch) => Ok(Fetched::Superseded),
        };

        let mut schedule = self.schedule();
        if !matches!(result, Ok(Fetched::Superseded)) {
            schedule.ended = (schedule.ended.0 + 1, context.epoch);
        }
        match result {
            Ok(Fetched::Features { server_interval }) => {
                if !self.configured.is_zero() {
                    schedule.interval = server_interval.unwrap_or(self.configured);
                }
                schedule.fresh_until = Some(started + schedule.interval);
            }
            Ok(Fetched::Unchanged) => schedule.fresh_until = Some(started + schedule.interval),
            Ok(Fetched::Superseded) => {}
            Ok(Fetched::Stopped) => schedule.stopped = true,
            Err(error) => {
                schedule.fresh_until = Some(Instant::now() + schedule.interval);
                if self.configured.is_zero() {
                    self.gave_up.send_replace(Some(context.epoch));
                }
                // with nothing held, as the application's logger may use the provider
                drop(schedule);
                drop(in_flight);
                log::warn!("could not fetch the features: {error}");
            }
        }
    }

    /// When a request for the current context that failed can be made again, or an interval from now if none has ended.
    fn next_try(&self) -> Instant {
        let epoch = self.repository.status().epoch;
        let schedule = self.schedule();
        let (count, ended_epoch) = schedule.ended;
        let now = Instant::now();
        let ended = schedule.fresh_until.filter(|until| count > 0 && ended_epoch == epoch && *until > now);
        ended.unwrap_or(now + schedule.interval)
    }

    /// Each wait begins when the last poll ended, so a slow server is never polled faster than the interval.
    async fn poll_actively(&self, first: Request) {
        let mut request = first;
        loop {
            self.request(request).await;
            request = Request::Forced;
            let interval = {
                let schedule = self.schedule();
                if schedule.stopped || self.configured.is_zero() {
                    return; // an interval of 0 is one poll
                }
                schedule.interval
            };
            sleep(interval).await;
        }
    }
}

impl PollingTransport {
    /// Asks again, at most once an interval, for as long as this is polled: for something that waits for features, as
    /// nothing else may ask when polling is passive. It never ends.
    pub(crate) async fn keep_asking(&self) {
        if !self.0.passive || self.0.configured.is_zero() {
            return std::future::pending().await;
        }
        loop {
            sleep_until(self.0.next_try()).await;
            self.refresh_if_stale().await;
        }
    }

    /// Waits until the request for the current context has failed and nothing asks again by itself.
    pub(crate) async fn gives_up(&self) {
        let mut gave_up = self.0.gave_up.subscribe();
        let current = |epoch: &Option<u64>| *epoch == Some(self.0.repository.status().epoch);
        if gave_up.wait_for(current).await.is_err() {
            std::future::pending().await // it is not dropped while this has it
        }
    }

    /// Whether polling is passive, and asks when a flag is next resolved.
    pub(crate) fn is_due(&self) -> bool {
        self.0.passive && !self.0.configured.is_zero() && self.0.is_stale()
    }

    /// Whether nothing asks again by itself after a request that failed.
    pub(crate) fn asks_once(&self) -> bool {
        self.0.configured.is_zero()
    }
}

#[async_trait]
impl Transport for PollingTransport {
    async fn start(&self) {
        let poller = self.0.clone();
        let mut schedule = self.0.schedule();
        if schedule.closed {
            return;
        }
        self.0.gave_up.send_replace(None); // this asks again
                                           // a context's request may have been made already, or be under way
        let first = Request::Context { ended: schedule.ended.0 };
        if poller.passive {
            tokio::spawn(async move { poller.request(first).await });
        } else {
            let task = tokio::spawn(async move { poller.poll_actively(first).await });
            schedule.active_task = Some(task.abort_handle());
        }
    }

    async fn context_changed(&self) {
        let poller = self.0.clone();
        let request = Request::Context { ended: poller.schedule().ended.0 };
        // on a task of its own, so that it carries on if the caller stops waiting
        let _ = tokio::spawn(async move { poller.request(request).await }).await;
    }

    async fn refresh_if_stale(&self) {
        if self.is_due() {
            let poller = self.0.clone();
            let _ = tokio::spawn(async move { poller.request(Request::IfStale).await }).await;
        }
    }

    fn close(&self) {
        let mut schedule = self.0.schedule();
        schedule.closed = true;
        if let Some(task) = schedule.active_task.take() {
            task.abort();
        }
        drop(schedule);
        self.0.closed.send_replace(true);
    }
}

impl Drop for PollingTransport {
    fn drop(&mut self) {
        self.close();
    }
}

/// An ETag, and what it was given for.
pub(crate) type StoredEtag = Mutex<Option<(u64, String)>>;

/// The ETag held, if it was given for this epoch's context.
pub(crate) fn etag_for(stored: &StoredEtag, epoch: u64) -> Option<String> {
    let stored = stored.lock().unwrap_or_else(PoisonError::into_inner);
    stored.as_ref().filter(|(given_for, _)| *given_for == epoch).map(|(_, etag)| etag.clone())
}

pub(crate) fn store_etag(stored: &StoredEtag, epoch: u64, etag: Option<String>) {
    *stored.lock().unwrap_or_else(PoisonError::into_inner) = etag.map(|etag| (epoch, etag));
}

/// An error with its causes: reqwest's own message leaves out what went wrong, and has the whole URL, which can hold an
/// API key, a password or the user's context. This has only its host (`request_url.in_logs`).
pub(crate) fn describe(error: reqwest::Error) -> String {
    let host = error.url().map(|url| format!("{}: ", url.origin().ascii_serialization()));
    let error = error.without_url();
    let mut text = format!("{}{error}", host.unwrap_or_default());
    let mut cause = std::error::Error::source(&error);
    while let Some(error) = cause {
        text = format!("{text}: {error}");
        cause = error.source();
    }
    text
}

/// Polls FeatureHub Edge.
pub(crate) struct EdgeFetch {
    client: reqwest::Client,
    url: EdgeUrl,
    api_key: String,
    headers: HeaderMap,
    min_server_interval: Duration,
    etag: StoredEtag,
}

impl EdgeFetch {
    pub(crate) fn new(target: &TransportTarget, host: &str, api_key: &str) -> Self {
        Self {
            client: target.http_client.clone(),
            url: EdgeUrl::new(host),
            api_key: api_key.to_owned(),
            headers: target.headers.clone(),
            min_server_interval: target.limits.min_server_interval,
            etag: StoredEtag::default(),
        }
    }

    /// The shortest interval the environments ask for, ignoring any below the minimum.
    fn server_interval(&self, environments: &[Value]) -> Option<Duration> {
        environments
            .iter()
            .filter_map(|environment| environment.get("pollInterval")?.as_f64())
            .filter(|seconds| seconds.fract() == 0.0 && *seconds > 0.0)
            .filter_map(|seconds| Duration::try_from_secs_f64(seconds).ok())
            .filter(|interval| *interval >= self.min_server_interval)
            .min()
    }
}

/// Every environment's features. FeatureHub always sends a list of environments: anything else came from something
/// in between, and is an error.
fn features_of(environments: &[Value]) -> Result<Vec<FeatureState>, String> {
    let mut features = Vec::new();
    for environment in environments {
        let environment = match environment {
            Value::Null => continue,
            Value::Object(environment) => environment,
            _ => return Err("the response holds something other than environments".into()),
        };
        match environment.get("features") {
            None | Some(Value::Null) => {}
            Some(list) => {
                features.extend(decode_features(list).ok_or("an environment's features are not a list")?);
            }
        }
    }
    Ok(features)
}

#[async_trait]
impl Fetch for EdgeFetch {
    async fn fetch(
        &self,
        repository: &FeatureRepository,
        context: &SourceContext,
    ) -> Result<Fetched, String> {
        let mut request =
            self.client.get(self.url.polling(&self.api_key, context)).headers(self.headers.clone());
        if !context.header.is_empty() {
            request = request.header(CONTEXT_HEADER, &context.header);
        }
        let etag = etag_for(&self.etag, context.epoch);
        let conditional = etag.is_some();
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        let response = request.send().await.map_err(describe)?;

        let status = response.status();
        match status.as_u16() {
            200 | 236 => {}
            304 if conditional => return Ok(Fetched::Unchanged),
            400..=499 => {
                if !repository.connection_failed_at(Some(context.epoch)) {
                    return Ok(Fetched::Superseded);
                }
                log::error!(
                    "FeatureHub rejected the request for features ({}): check the API key",
                    status.as_u16()
                );
                return Ok(Fetched::Stopped);
            }
            _ => return Err(format!("FeatureHub answered {}", status.as_u16())),
        }

        let etag = response.headers().get(ETAG).and_then(|etag| etag.to_str().ok()).map(Into::into);
        let body = response.bytes().await.map_err(describe)?;
        let body: Value = serde_json::from_slice(&body).map_err(|error| format!("invalid JSON: {error}"))?;
        let environments = body.as_array().ok_or("the response is not a list of environments")?;
        let features = features_of(environments)?;
        if !repository.set_features_at(Some(context.epoch), features, Source::FeatureHub) {
            return Ok(Fetched::Superseded);
        }
        store_etag(&self.etag, context.epoch, etag);
        if status == StatusCode::from_u16(236).unwrap_or_default() {
            let stopped = repository.mark_environment_stale_at(Some(context.epoch));
            return Ok(if stopped { Fetched::Stopped } else { Fetched::Superseded });
        }
        Ok(Fetched::Features { server_interval: self.server_interval(environments) })
    }
}
