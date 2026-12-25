//! How features get from a source to the repository (featurehub-protocol.yaml `transport`).

pub(crate) mod edge;
pub(crate) mod polling;
pub(crate) mod snapshot;
pub(crate) mod sse;
pub(crate) mod streaming;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::HeaderMap;

use crate::repository::FeatureRepository;

/// How features are fetched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectMode {
    /// A connection is held open, and changes arrive as they are made.
    Streaming,
    /// Features are fetched every poll interval.
    ActivePolling,
    /// Features are fetched as flags are resolved, if the ones held are older than the poll interval.
    PassivePolling,
}

/// When a streaming connection that has ended is opened again.
///
/// The wait is the delay, multiplied by [`multiplier`](Self::multiplier) for each failure in a row after the first,
/// and at most [`max_delay`](Self::max_delay).
#[derive(Clone, Debug)]
pub struct ReconnectPolicy {
    /// The first wait after a network error, or a dropped connection: 3 seconds by default. The server may replace it.
    pub network_delay: Duration,
    /// The first wait after an HTTP status that is retried, such as a 503: 30 seconds by default.
    pub status_delay: Duration,
    /// How much the wait grows with each failure in a row: 2 by default, and at least 1.
    pub multiplier: f64,
    /// The longest wait: 5 minutes by default.
    pub max_delay: Duration,
    /// How many failures in a row to stop after, for good. There is no limit by default.
    pub max_attempts: Option<u32>,
    /// The most of each wait that is taken off at random, so that clients do not all return at once: 0.25 by default.
    pub jitter: f64,
    /// Whether to try again after an HTTP status. A 4xx never is, whatever this says; anything else is by default.
    pub retry_status: fn(u16) -> bool,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            network_delay: Duration::from_secs(3),
            status_delay: Duration::from_secs(30),
            multiplier: 2.0,
            max_delay: Duration::from_secs(5 * 60),
            max_attempts: None,
            jitter: 0.25,
            retry_status: |_| true,
        }
    }
}

impl ReconnectPolicy {
    /// No configuration makes a tight loop.
    const MIN_DELAY: Duration = Duration::from_millis(100);

    /// The wait before the attempt that follows `failures` failures in a row, with `random` from 0 to 1.
    pub(crate) fn delay(&self, base: Duration, failures: u32, random: f64) -> Duration {
        let growth = self.multiplier.max(1.0).powi(failures.saturating_sub(1).min(1000) as i32);
        let delay = (base.as_secs_f64() * growth).min(self.max_delay.as_secs_f64());
        let delay = delay * (1.0 - self.jitter.clamp(0.0, 1.0) * random);
        Duration::try_from_secs_f64(delay).unwrap_or(self.max_delay).max(Self::MIN_DELAY)
    }
}

/// Lower limits that only this crate's own tests, and test mode, change.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) min_poll_interval: Duration,
    /// The smallest `pollInterval` taken from the server.
    pub(crate) min_server_interval: Duration,
    /// A streaming connection that ends sooner than this did not come from a healthy Edge.
    pub(crate) short_connection: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            min_poll_interval: Duration::from_secs(5),
            min_server_interval: Duration::from_secs(5),
            short_connection: Duration::from_secs(10),
        }
    }
}

/// What a transport is given.
#[derive(Clone)]
#[non_exhaustive]
pub struct TransportTarget {
    /// The repository to fill. If the source [is sent the context](Self::sends_context), fill it through a
    /// [`receiver`](FeatureRepository::receiver).
    pub repository: Arc<FeatureRepository>,
    /// The FeatureHub Edge URL, if configured.
    pub host: Option<String>,
    /// The FeatureHub API key, if configured.
    pub api_key: Option<String>,
    /// Your own server's features URL, if configured.
    pub features_url: Option<String>,
    /// How to fetch features.
    pub mode: ConnectMode,
    /// How often to poll. Zero is once.
    pub poll_interval: Duration,
    /// Headers for every request.
    pub headers: HeaderMap,
    /// When to reconnect a stream.
    pub reconnect_policy: ReconnectPolicy,
    /// How long opening a stream may take.
    pub connect_timeout: Option<Duration>,
    /// How long a stream may go without data.
    pub read_timeout: Option<Duration>,
    /// How long a polling request may take.
    pub request_timeout: Option<Duration>,
    /// The HTTP client to use.
    pub http_client: reqwest::Client,
    /// Whether the source evaluates features for the context it is sent.
    pub sends_context: bool,
    pub(crate) limits: Limits,
}

/// Moves features from a source into the repository.
///
/// Give a full set with [`FeatureRepository::set_features`], and call [`FeatureRepository::connection_failed`] if the
/// source has rejected you for good. A lost connection that you are going to restore needs no call.
///
/// If the source is sent the context, take a [`receiver`](FeatureRepository::receiver) for each request or connection
/// instead: it has the context to send, and the same methods. What arrives for the context there was before a change no
/// longer applies, and only a receiver can tell. Anything given to the repository itself is taken to be the current
/// context's.
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    /// Begins fetching. It may return before any features have arrived.
    async fn start(&self);

    /// The context has changed, or the application has asked for it again: fetch features for it, unless they have
    /// arrived. Only called if the transport sends the context.
    async fn context_changed(&self);

    /// A flag is about to be resolved: fetch the features if they are older than the poll interval.
    async fn refresh_if_stale(&self) {}

    /// Stops, and releases connections.
    fn close(&self);
}

/// The SDK's own headers: the application's are never sent under these names.
pub(crate) fn is_protocol_header(name: &str) -> bool {
    ["x-featurehub", "if-none-match", "last-event-id"].iter().any(|own| name.eq_ignore_ascii_case(own))
}
