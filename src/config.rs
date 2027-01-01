//! The provider's configuration, its validation, and the environment variables that complete it
//! (featurehub-protocol.yaml `providers`).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

use crate::interceptor::{Interceptors, ValueInterceptor};
use crate::provider::FeatureHubProvider;
use crate::repository::FeatureRepository;
use crate::store::FeatureStore;
use crate::strategy::matchers::parse_bool;
use crate::transport::polling::{EdgeFetch, PollingTransport};
use crate::transport::snapshot::SnapshotFetch;
use crate::transport::streaming::StreamingTransport;
use crate::transport::{
    is_protocol_header, ConnectMode, Limits, ReconnectPolicy, Transport, TransportTarget,
};
use crate::usage::UsagePlugin;

const DEFAULT_WAIT: Duration = Duration::from_secs(10);
/// Edge may send nothing for 5 minutes, so a stream is only treated as dropped after longer.
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(6 * 60);
const QUIET_CONNECTION: Duration = Duration::from_secs(5 * 60);

/// A configuration the provider cannot run with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError(String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn error<T>(message: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(message.into()))
}

type TransportFactory = Box<dyn FnOnce(TransportTarget) -> Arc<dyn Transport> + Send>;
type Environment = Box<dyn Fn(&str) -> Option<String> + Send>;

/// Configures a [`FeatureHubProvider`].
///
/// What is not set here is taken from the `FEATUREHUB_*` environment variables, if they are set.
#[must_use]
pub struct FeatureHubProviderBuilder {
    host: Option<String>,
    api_key: Option<String>,
    features_url: Option<String>,
    send_context: bool,
    mode: Option<ConnectMode>,
    poll_interval: Option<Duration>,
    wait_for_ready: Duration,
    headers: Vec<(String, String)>,
    reconnect_policy: Option<ReconnectPolicy>,
    connect_timeout: Option<Duration>,
    read_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    http_client: Option<reqwest::Client>,
    transport: Option<TransportFactory>,
    stores: Vec<Arc<dyn FeatureStore>>,
    interceptors: Interceptors,
    usage_plugins: Vec<Arc<dyn UsagePlugin>>,
    environment: Environment,
    pub(crate) limits: Limits,
}

/// A valid configuration.
pub(crate) struct Config {
    pub(crate) repository: Arc<FeatureRepository>,
    pub(crate) transport: Option<Arc<dyn Transport>>,
    /// The same transport, if it is the SDK's own polling.
    pub(crate) polling: Option<Arc<PollingTransport>>,
    pub(crate) host: Option<String>,
    pub(crate) api_key: Option<String>,
    pub(crate) features_url: Option<String>,
    /// The source evaluates the features, for the context it is sent.
    pub(crate) sends_context: bool,
    pub(crate) wait_for_ready: Duration,
    pub(crate) stores: Vec<Arc<dyn FeatureStore>>,
    pub(crate) interceptors: Interceptors,
    pub(crate) usage_plugins: Vec<Arc<dyn UsagePlugin>>,
    #[cfg(test)]
    pub(crate) target: TransportTarget,
}

impl Default for FeatureHubProviderBuilder {
    fn default() -> Self {
        Self {
            host: None,
            api_key: None,
            features_url: None,
            send_context: false,
            mode: None,
            poll_interval: None,
            wait_for_ready: DEFAULT_WAIT,
            headers: Vec::new(),
            reconnect_policy: None,
            connect_timeout: None,
            read_timeout: None,
            request_timeout: None,
            http_client: None,
            transport: None,
            stores: Vec::new(),
            interceptors: Interceptors::default(),
            usage_plugins: Vec::new(),
            environment: Box::new(|name| std::env::var(name).ok()),
            limits: Limits::default(),
        }
    }
}

impl FeatureHubProviderBuilder {
    /// The FeatureHub Edge URL. Otherwise `FEATUREHUB_EDGE_URL`.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// The API key. Otherwise `FEATUREHUB_CLIENT_API_KEY`, or else `FEATUREHUB_SERVER_API_KEY`.
    ///
    /// Strategies are evaluated in this process for a client-evaluated key (one containing `*`), which is what a
    /// server that acts for many users needs, with a context for each call.
    ///
    /// FeatureHub evaluates them for a server-evaluated key, which is for one user, one provider and one context,
    /// never more. Another user's context is refused with `InvalidContext`: close the provider and create a new one.
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Fetches features from your own server, which serves them from
    /// [`FeatureHubProvider::serve_snapshot`] or its equivalent in another SDK, instead of from FeatureHub.
    pub fn features_url(mut self, url: impl Into<String>) -> Self {
        self.features_url = Some(url.into());
        self
    }

    /// Whether your own server (or a custom transport) is sent the context, and evaluates the features for it. By
    /// default it is not: strategies are evaluated here, so the server has to send them. Not used with an API key,
    /// which decides this itself.
    ///
    /// A provider that sends the context is for one user and one context, never more, as with a server-evaluated key.
    /// Another user's context is refused.
    pub fn send_context(mut self, send_context: bool) -> Self {
        self.send_context = send_context;
        self
    }

    /// How to fetch features. Otherwise `FEATUREHUB_CONNECT_TYPE` (`active`, `passive` or `streaming`); otherwise
    /// polling if there is a poll interval, or else streaming.
    pub fn mode(mut self, mode: ConnectMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// How often to poll, actively or passively. Otherwise `FEATUREHUB_CONNECT_INTERVAL`.
    ///
    /// At least 5 seconds, or zero to fetch once and never again.
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = Some(interval);
        self
    }

    /// The longest to wait for features: to initialise, and, with a server-evaluated key, when its one user's
    /// attributes change. A change waits for the one before it first, and this is then from when it is asked for itself,
    /// so reading a flag can take longer than this.
    /// 10 seconds by default.
    pub fn wait_for_ready(mut self, wait: Duration) -> Self {
        self.wait_for_ready = wait;
        self
    }

    /// A header for every request: for a gateway or proxy, say. `x-featurehub`, `If-None-Match` and `Last-Event-ID`
    /// are the SDK's own, and are never sent from here.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// When to reconnect a stream. Otherwise [`ReconnectPolicy::default`], with `FEATUREHUB_SSE_INITIAL_RETRY_DELAY`,
    /// `FEATUREHUB_SSE_MAX_RETRY_DELAY` and `FEATUREHUB_SSE_BACKOFF_MULTIPLIER`.
    pub fn reconnect_policy(mut self, policy: ReconnectPolicy) -> Self {
        self.reconnect_policy = Some(policy);
        self
    }

    /// How long opening a stream may take. Otherwise `FEATUREHUB_SSE_CONNECT_TIMEOUT`; unlimited by default, as is
    /// zero.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// How long a stream may go without data before it is opened again. Otherwise `FEATUREHUB_SSE_READ_TIMEOUT`;
    /// 6 minutes by default, and zero is unlimited. A healthy stream can be silent for 5 minutes.
    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = Some(timeout);
        self
    }

    /// How long a polling request may take. Otherwise `FEATUREHUB_POLLING_REQ_TIMEOUT`; unlimited by default, as is
    /// zero.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// The HTTP client to use: one with a proxy, say. The SDK's own does not follow redirects.
    ///
    /// Do not give it `x-featurehub`, `If-None-Match` or `Last-Event-ID` as default headers. They would be sent
    /// whenever the SDK has no value of its own for them, which it cannot prevent, and could hold back updates or get
    /// another context's values.
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }

    /// Fetches features with a transport of your own.
    pub fn transport<T: Transport>(
        mut self,
        factory: impl FnOnce(TransportTarget) -> T + Send + 'static,
    ) -> Self {
        self.transport = Some(Box::new(|target| Arc::new(factory(target))));
        self
    }

    /// Adds a feature store. Stores are attached in order, before the connection starts.
    pub fn store(mut self, store: impl FeatureStore) -> Self {
        self.stores.push(Arc::new(store));
        self
    }

    /// Adds an interceptor that can override the value of any feature, locked ones included. The first that has a
    /// value for a feature wins.
    pub fn interceptor(mut self, interceptor: impl ValueInterceptor) -> Self {
        self.interceptors.add(interceptor, true);
        self
    }

    /// Adds an interceptor that cannot override a locked feature.
    pub fn interceptor_respecting_locks(mut self, interceptor: impl ValueInterceptor) -> Self {
        self.interceptors.add(interceptor, false);
        self
    }

    /// Adds a plugin that receives the events given to [`FeatureHubProvider::track`].
    pub fn usage_plugin(mut self, plugin: impl UsagePlugin) -> Self {
        self.usage_plugins.push(Arc::new(plugin));
        self
    }

    /// Checks the configuration and makes the provider. Nothing is fetched until it is given to OpenFeature.
    pub fn build(self) -> Result<FeatureHubProvider, ConfigError> {
        Ok(FeatureHubProvider::new(self.into_config()?))
    }

    #[cfg(test)]
    pub(crate) fn environment(mut self, variables: &[(&str, &str)]) -> Self {
        let variables: std::collections::HashMap<String, String> =
            variables.iter().map(|(name, value)| ((*name).into(), (*value).into())).collect();
        self.environment = Box::new(move |name| variables.get(name).cloned());
        self
    }

    /// A variable's value, trimmed. An empty one is not set.
    fn variable(&self, name: &str) -> Option<String> {
        (self.environment)(name).map(|value| value.trim().to_owned()).filter(|value| !value.is_empty())
    }

    fn duration_variable(&self, name: &str) -> Result<Option<Duration>, ConfigError> {
        match self.variable(name) {
            None => Ok(None),
            Some(text) => match parse_duration(&text) {
                Some(duration) => Ok(Some(duration)),
                None => error(format!(
                    "{name} is \"{text}\", which is not a duration: a number and a unit (ms, s, m or h), such as 30s"
                )),
            },
        }
    }

    /// The mode and interval, from the code and then the environment (`mode_selection`).
    fn connection(&self, own_server: bool) -> Result<(ConnectMode, Duration), ConfigError> {
        const TYPE: &str = "FEATUREHUB_CONNECT_TYPE";
        const INTERVAL: &str = "FEATUREHUB_CONNECT_INTERVAL";
        if self.transport.is_some() {
            let default = if self.poll_interval.is_some() || own_server {
                ConnectMode::ActivePolling
            } else {
                ConnectMode::Streaming
            };
            return Ok((self.mode.unwrap_or(default), self.poll_interval.unwrap_or_default()));
        }

        let chosen = match (self.mode, self.variable(TYPE)) {
            (Some(mode), _) => Some(mode),
            (None, None) => None,
            (None, Some(text)) => Some(match text.to_ascii_lowercase().as_str() {
                "active" => ConnectMode::ActivePolling,
                "passive" => ConnectMode::PassivePolling,
                "streaming" => ConnectMode::Streaming,
                _ => return error(format!("{TYPE} is \"{text}\", not active, passive or streaming")),
            }),
        };
        let has_interval = self.poll_interval.is_some() || self.variable(INTERVAL).is_some();
        let mode = chosen.unwrap_or(if has_interval || own_server {
            ConnectMode::ActivePolling
        } else {
            ConnectMode::Streaming
        });
        if mode == ConnectMode::Streaming {
            if own_server {
                return error("your own server (features_url) can only be polled, not streamed from");
            }
            if self.variable(INTERVAL).is_some() {
                log::warn!("{INTERVAL} is not used: features are streamed");
            }
            return Ok((mode, Duration::ZERO));
        }

        let interval = match self.poll_interval {
            Some(interval) => interval,
            None => match self.duration_variable(INTERVAL)? {
                Some(interval) => interval,
                None => return error(format!("polling needs a poll interval, in code or as {INTERVAL}")),
            },
        };
        if !interval.is_zero() && interval < self.limits.min_poll_interval {
            return error(format!(
                "the poll interval is {interval:?}: it must be 0 (fetch once), or at least {:?}",
                self.limits.min_poll_interval
            ));
        }
        Ok((mode, interval))
    }

    fn policy(&self) -> Result<ReconnectPolicy, ConfigError> {
        const MULTIPLIER: &str = "FEATUREHUB_SSE_BACKOFF_MULTIPLIER";
        if let Some(policy) = &self.reconnect_policy {
            if policy.multiplier.is_nan() || policy.multiplier < 1.0 {
                return error("the reconnect policy's multiplier must be at least 1");
            }
            return Ok(policy.clone());
        }
        let mut policy = ReconnectPolicy::default();
        if let Some(delay) = self.duration_variable("FEATUREHUB_SSE_INITIAL_RETRY_DELAY")? {
            policy.network_delay = delay;
        }
        if let Some(delay) = self.duration_variable("FEATUREHUB_SSE_MAX_RETRY_DELAY")? {
            policy.max_delay = delay;
        }
        if let Some(text) = self.variable(MULTIPLIER) {
            policy.multiplier = match parse_decimal(&text) {
                Some(multiplier) if multiplier >= 1.0 => multiplier,
                _ => return error(format!("{MULTIPLIER} is \"{text}\", not a number of at least 1")),
            };
        }
        Ok(policy)
    }

    pub(crate) fn into_config(mut self) -> Result<Config, ConfigError> {
        const TEST_POLLING: &str = "FEATUREHUB_TEST_POLLING";
        // For test processes only. The specification says it must not be documented for applications.
        if self.variable(TEST_POLLING).and_then(|value| parse_bool(&value)) == Some(true) {
            log::warn!("{TEST_POLLING} is on: there is no minimum poll interval. It is for tests only");
            self.limits.min_poll_interval = Duration::ZERO;
            self.limits.min_server_interval = Duration::from_secs(1);
        }

        let given = |value: Option<String>| value.filter(|value| !value.trim().is_empty());
        let features_url = given(self.features_url.take());
        let (mut host, mut api_key) = (given(self.host.take()), given(self.api_key.take()));
        if features_url.is_some() {
            if host.is_some() || api_key.is_some() {
                return error("give either a features_url, or a host and API key, not both");
            }
        } else {
            host = host.or_else(|| self.variable("FEATUREHUB_EDGE_URL"));
            api_key = api_key
                .or_else(|| self.variable("FEATUREHUB_CLIENT_API_KEY"))
                .or_else(|| self.variable("FEATUREHUB_SERVER_API_KEY"));
        }
        match (&host, &api_key) {
            (Some(_), None) => return error("there is a FeatureHub host, but no API key"),
            (None, Some(_)) => return error("there is a FeatureHub API key, but no host"),
            _ => {}
        }
        for (name, url) in [("host", &host), ("features_url", &features_url)] {
            if let Some(url) = url {
                check_url(name, url)?;
            }
        }
        if host.is_none() && features_url.is_none() && self.transport.is_none() && self.stores.is_empty() {
            return error(
                "there is nothing to get features from: give a host and API key, a features_url or a store",
            );
        }

        let has_source = host.is_some() || features_url.is_some() || self.transport.is_some();
        let sends_context =
            has_source && api_key.as_ref().map_or(self.send_context, |api_key| !api_key.contains('*'));
        let (mode, poll_interval) = if has_source {
            self.connection(features_url.is_some())?
        } else {
            (ConnectMode::Streaming, Duration::ZERO)
        };

        let unlimited = |timeout: Duration| Some(timeout).filter(|timeout| !timeout.is_zero());
        let connect_timeout = match self.connect_timeout {
            Some(timeout) => Some(timeout),
            None => self.duration_variable("FEATUREHUB_SSE_CONNECT_TIMEOUT")?,
        };
        let read_timeout = match self.read_timeout {
            Some(timeout) => timeout,
            None => self.duration_variable("FEATUREHUB_SSE_READ_TIMEOUT")?.unwrap_or(DEFAULT_READ_TIMEOUT),
        };
        let request_timeout = match self.request_timeout {
            Some(timeout) => Some(timeout),
            None => self.duration_variable("FEATUREHUB_POLLING_REQ_TIMEOUT")?,
        };
        if mode == ConnectMode::Streaming
            && has_source
            && !read_timeout.is_zero()
            && read_timeout <= QUIET_CONNECTION
        {
            log::warn!(
                "the stream's read timeout is {read_timeout:?}, but FeatureHub can send nothing for 5 minutes: \
                 healthy connections will be dropped"
            );
        }

        let http_client = match self.http_client.take() {
            Some(client) => client,
            None => new_http_client()?,
        };
        let target = TransportTarget {
            repository: FeatureRepository::new(),
            host,
            api_key,
            features_url,
            mode,
            poll_interval,
            headers: header_map(&self.headers)?,
            reconnect_policy: self.policy()?,
            connect_timeout: connect_timeout.and_then(unlimited),
            read_timeout: unlimited(read_timeout),
            request_timeout: request_timeout.and_then(unlimited),
            http_client,
            sends_context,
            limits: self.limits,
        };
        let (transport, polling) = match self.transport.take() {
            Some(factory) => (Some(factory(target.clone())), None),
            None => built_in_transport(&target),
        };
        Ok(Config {
            repository: target.repository.clone(),
            transport,
            polling,
            host: target.host.clone(),
            api_key: target.api_key.clone(),
            features_url: target.features_url.clone(),
            sends_context,
            wait_for_ready: self.wait_for_ready,
            stores: self.stores,
            interceptors: self.interceptors,
            usage_plugins: self.usage_plugins,
            #[cfg(test)]
            target,
        })
    }
}

/// The SDK's own transport, and the same one again if it polls.
fn built_in_transport(
    target: &TransportTarget,
) -> (Option<Arc<dyn Transport>>, Option<Arc<PollingTransport>>) {
    let polling = match (&target.features_url, &target.host, &target.api_key) {
        (Some(url), ..) => PollingTransport::new(target, SnapshotFetch::new(target, url)),
        (None, Some(host), Some(api_key)) if target.mode == ConnectMode::Streaming => {
            return (Some(Arc::new(StreamingTransport::new(target, host, api_key))), None);
        }
        (None, Some(host), Some(api_key)) => {
            PollingTransport::new(target, EdgeFetch::new(target, host, api_key))
        }
        _ => return (None, None),
    };
    let polling = Arc::new(polling);
    (Some(polling.clone()), Some(polling))
}

/// Redirects are not followed: they are not a valid answer from Edge, and would take the headers elsewhere.
pub(crate) fn new_http_client() -> Result<reqwest::Client, ConfigError> {
    let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build();
    client.map_err(|cause| ConfigError(format!("could not make an HTTP client: {cause}")))
}

/// Checks that a setting is a URL that can be requested. The error does not have it, as it can hold a password or token.
pub(crate) fn check_url(setting: &str, url: &str) -> Result<(), ConfigError> {
    let parsed = reqwest::Url::parse(url);
    let valid = parsed.is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.has_host());
    if valid && !has_escape_in_host(url) {
        Ok(())
    } else {
        error(format!("the {setting} is not an http or https URL"))
    }
}

/// Whether the host name of a valid http or https URL has a `%` in it: it is most likely a mistyped password, which
/// parsing it would decode, and errors would then have (`request_url.host_name_escapes`).
fn has_escape_in_host(url: &str) -> bool {
    // as the parser reads it: without tabs and line breaks, and with any number of slashes, of either kind
    let url = url.replace(['\t', '\n', '\r'], "");
    let rest = url.split_once(':').map_or("", |(_, rest)| rest).trim_start_matches(['/', '\\']);
    let authority = rest.split(['/', '\\', '?', '#']).next().unwrap_or_default();
    let host = authority.rsplit('@').next().unwrap_or_default();
    !host.starts_with('[') && host.contains('%')
}

/// The application's headers, without any that are the SDK's own.
pub(crate) fn header_map(headers: &[(String, String)]) -> Result<HeaderMap, ConfigError> {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        if is_protocol_header(name) {
            log::warn!("the header {name} is not sent: it is one of the SDK's own");
            continue;
        }
        let Ok(header) = HeaderName::from_bytes(name.as_bytes()) else {
            return error(format!("\"{name}\" is not a valid header name"));
        };
        let Ok(value) = HeaderValue::from_str(value) else {
            return error(format!("the value of the header {name} is not valid"));
        };
        map.append(header, value);
    }
    Ok(map)
}

/// `^[0-9]+(\.[0-9]+)?$`
fn parse_decimal(text: &str) -> Option<f64> {
    if text.starts_with(['+', '-']) {
        return None;
    }
    crate::js::strict_number(text)
}

/// `^(0|[0-9]+(\.[0-9]+)?(ms|s|m|h))$`
fn parse_duration(text: &str) -> Option<Duration> {
    if text == "0" {
        return Some(Duration::ZERO);
    }
    let unit = text.find(|c: char| c.is_ascii_alphabetic())?;
    let (number, unit) = text.split_at(unit);
    let seconds = match unit {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        "h" => 3600.0,
        _ => return None,
    };
    Duration::try_from_secs_f64(parse_decimal(number)? * seconds).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLIENT_KEY: &str = "default/ling/orm*kwong";
    const SERVER_KEY: &str = "default/ling/orm";

    fn builder(variables: &[(&str, &str)]) -> FeatureHubProviderBuilder {
        FeatureHubProviderBuilder::default().environment(variables)
    }

    fn edge(variables: &[(&str, &str)]) -> FeatureHubProviderBuilder {
        builder(variables).host("http://edge").api_key(CLIENT_KEY)
    }

    fn connection(builder: FeatureHubProviderBuilder) -> Result<(ConnectMode, u128), String> {
        let target = builder.into_config().map_err(|error| error.to_string())?.target;
        Ok((target.mode, target.poll_interval.as_millis()))
    }

    use ConnectMode::{ActivePolling, PassivePolling, Streaming};

    #[test]
    fn modes_come_from_the_code_then_the_environment() {
        const TYPE: &str = "FEATUREHUB_CONNECT_TYPE";
        const INTERVAL: &str = "FEATUREHUB_CONNECT_INTERVAL";
        assert_eq!(connection(edge(&[])), Ok((Streaming, 0)));
        assert_eq!(connection(edge(&[(TYPE, ""), (INTERVAL, " ")])), Ok((Streaming, 0)));
        assert_eq!(connection(edge(&[]).api_key(SERVER_KEY)), Ok((Streaming, 0)));
        assert_eq!(connection(edge(&[(INTERVAL, "30s")])), Ok((ActivePolling, 30_000)));
        assert_eq!(connection(edge(&[(TYPE, "ACTIVE"), (INTERVAL, "0")])), Ok((ActivePolling, 0)));
        assert_eq!(
            connection(edge(&[(TYPE, " passive "), (INTERVAL, " 1.5m ")])),
            Ok((PassivePolling, 90_000))
        );
        assert_eq!(connection(edge(&[(TYPE, "streaming"), (INTERVAL, "30s")])), Ok((Streaming, 0)));

        let ten = Duration::from_secs(10);
        assert_eq!(connection(edge(&[]).poll_interval(ten)), Ok((ActivePolling, 10_000)));
        assert_eq!(connection(edge(&[(TYPE, "passive")]).poll_interval(ten)), Ok((PassivePolling, 10_000)));
        assert_eq!(
            connection(edge(&[(TYPE, "active"), (INTERVAL, "9s")]).mode(Streaming)),
            Ok((Streaming, 0))
        );
        assert_eq!(connection(edge(&[(INTERVAL, "9s")]).mode(PassivePolling)), Ok((PassivePolling, 9_000)));

        for invalid in [&[(TYPE, "active")][..], &[(TYPE, "passive")], &[(TYPE, "sometimes")]] {
            assert!(connection(edge(invalid)).is_err(), "{invalid:?}");
        }

        let own = |variables| builder(variables).features_url("http://own/features");
        assert_eq!(connection(own(&[]).poll_interval(ten)), Ok((ActivePolling, 10_000)));
        assert_eq!(connection(own(&[(TYPE, "passive"), (INTERVAL, "5s")])), Ok((PassivePolling, 5_000)));
        assert!(connection(own(&[])).is_err());
        assert!(connection(own(&[(TYPE, "streaming")])).is_err());
        assert!(connection(own(&[]).mode(Streaming)).is_err());
    }

    #[test]
    fn connect_intervals() {
        let with = |interval| connection(edge(&[("FEATUREHUB_CONNECT_INTERVAL", interval)]));
        for (valid, millis) in [
            ("0", 0),
            ("0s", 0),
            ("5s", 5000),
            ("30s", 30_000),
            ("5000ms", 5000),
            ("1.5m", 90_000),
            ("1h", 3_600_000),
        ] {
            assert_eq!(with(valid), Ok((ActivePolling, millis)));
        }
        for invalid in
            ["30", "3s", "500ms", "1m30s", "-30s", "+30s", "30 s", "30S", "1us", ".5s", "5.s", "ten", "1.5"]
        {
            assert!(with(invalid).is_err(), "{invalid}");
        }
        for too_short in [Duration::from_secs(4), Duration::from_millis(1)] {
            assert!(connection(edge(&[]).poll_interval(too_short)).is_err());
            assert!(connection(builder(&[]).features_url("http://own").poll_interval(too_short)).is_err());
        }
    }

    #[test]
    fn test_polling_lowers_the_minimum() {
        for (value, allowed) in
            [("true", true), (" TRUE ", true), ("false", false), ("yes", false), ("", false)]
        {
            let variables = [("FEATUREHUB_TEST_POLLING", value), ("FEATUREHUB_CONNECT_INTERVAL", "500ms")];
            assert_eq!(connection(edge(&variables)).is_ok(), allowed, "{value}");
            let own = builder(&variables).features_url("http://own");
            assert_eq!(connection(own).is_ok(), allowed, "{value}");
        }
    }

    #[test]
    fn the_connection_comes_from_the_environment() {
        let variables = [
            ("FEATUREHUB_EDGE_URL", "http://edge"),
            ("FEATUREHUB_SERVER_API_KEY", SERVER_KEY),
            ("FEATUREHUB_CLIENT_API_KEY", CLIENT_KEY),
        ];
        let config = builder(&variables).into_config().unwrap();
        assert_eq!(config.host.as_deref(), Some("http://edge"));
        assert_eq!(config.api_key.as_deref(), Some(CLIENT_KEY));
        assert!(!config.sends_context);

        let config = builder(&variables[..2]).into_config().unwrap();
        assert_eq!(config.api_key.as_deref(), Some(SERVER_KEY));
        assert!(config.sends_context);

        // your own server is all there is to connect to
        let own = builder(&variables).features_url("http://own").poll_interval(Duration::ZERO);
        assert!(own.into_config().unwrap().host.is_none());
    }

    #[test]
    fn timeouts_and_delays_come_from_the_environment() {
        let variables = [
            ("FEATUREHUB_POLLING_REQ_TIMEOUT", "2s"),
            ("FEATUREHUB_SSE_CONNECT_TIMEOUT", "3s"),
            ("FEATUREHUB_SSE_READ_TIMEOUT", "7m"),
            ("FEATUREHUB_SSE_INITIAL_RETRY_DELAY", "500ms"),
            ("FEATUREHUB_SSE_MAX_RETRY_DELAY", "1h"),
            ("FEATUREHUB_SSE_BACKOFF_MULTIPLIER", "1.5"),
        ];
        let target = edge(&variables).into_config().unwrap().target;
        assert_eq!(target.request_timeout, Some(Duration::from_secs(2)));
        assert_eq!(target.connect_timeout, Some(Duration::from_secs(3)));
        assert_eq!(target.read_timeout, Some(Duration::from_secs(420)));
        assert_eq!(target.reconnect_policy.network_delay, Duration::from_millis(500));
        assert_eq!(target.reconnect_policy.max_delay, Duration::from_secs(3600));
        assert_eq!(target.reconnect_policy.multiplier, 1.5);
        assert!(edge(&[]).into_config().unwrap().target.read_timeout.unwrap() > QUIET_CONNECTION);

        for (name, _) in variables {
            for invalid in ["0.5x", "2x", "-1", "ten"] {
                assert!(edge(&[(name, invalid)]).into_config().is_err(), "{name}={invalid}");
            }
        }
        assert!(edge(&[("FEATUREHUB_SSE_BACKOFF_MULTIPLIER", "0.5")]).into_config().is_err());
        assert!(edge(&[("FEATUREHUB_SSE_BACKOFF_MULTIPLIER", "1")]).into_config().is_ok());
    }

    #[test]
    fn incomplete_and_conflicting_sources_are_errors() {
        let once = |builder: FeatureHubProviderBuilder| builder.poll_interval(Duration::ZERO);
        for invalid in [
            builder(&[]),
            builder(&[]).host("http://edge"),
            builder(&[]).api_key(CLIENT_KEY),
            builder(&[]).host("http://edge").api_key(" "),
            edge(&[]).features_url("http://own"),
            builder(&[]).features_url("http://own").api_key(CLIENT_KEY),
            builder(&[]).host("edge.example.com").api_key(CLIENT_KEY),
            edge(&[]).header("not a name", "x"),
        ] {
            assert!(once(invalid).into_config().is_err());
        }
    }

    #[test]
    fn the_sdks_own_headers_are_never_taken_from_the_application() {
        let builder = edge(&[])
            .header("X-FeatureHub", "userkey=fiona")
            .header("if-none-match", "\"pinned\"")
            .header("LAST-EVENT-ID", "9")
            .header("x-shop", "omu&co");
        let headers = builder.into_config().unwrap().target.headers;
        assert_eq!(headers.len(), 1);
        assert_eq!(headers["x-shop"], "omu&co");
    }

    #[test]
    fn a_host_name_with_an_escape_in_it_is_refused() {
        for url in [
            "http://always-wonder%C3%A9/",
            "https://always%2Dwonder",
            "HTTP:\\\\always%2Dwonder\\path",
            "http:always%2Dwonder?kwong",
            "http:///always%61wonder/",
            "https:///ling@always%C3%A9",
            "http:/\\always%61wonder/",
            "http:always%61wonder/",
            "http:/always%61wonder/",
            "http://\\/always%61wonder/",
            "http:\\/always%61wonder/",
            "http:/\t/always%2Dwonder#kwong",
            "\u{1} http://always%2Dwonder/",
            "\u{1}h\nttp://always%2Dwonder/",
            "http://ling:kwong@always%2Dwonder:8085/a@b",
        ] {
            assert!(reqwest::Url::parse(url).is_ok(), "{url} is refused by the parser");
            assert!(check_url("host", url).is_err(), "{url}");
        }
        for url in [
            "http://li%6Eg:kwong%40pastry@localhost:8085/isaan%20/%40?dish=%25#%25",
            "http://[::1]:8085/%25",
            "http://localhost?dish=%40",
        ] {
            assert!(check_url("host", url).is_ok(), "{url}");
        }
    }
}
