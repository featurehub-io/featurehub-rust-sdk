//! Changing features through FeatureHub Edge (featurehub-protocol.yaml `featurehub_edge.feature_updates`).

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE, RETRY_AFTER};
use serde_json::{json, Map, Value};
use time::format_description::well_known::Rfc2822;
use time::OffsetDateTime;

use crate::config::{check_url, header_map, new_http_client, ConfigError};
use crate::transport::edge::EdgeUrl;
use crate::transport::polling::describe;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

/// A change to a feature. Start with a value or a lock, and add the other if you need both.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FeatureUpdate(Map<String, Value>);

impl FeatureUpdate {
    /// Sets the value. A JSON feature's may be an object or list, or JSON text.
    pub fn value(value: impl Into<Value>) -> Self {
        Self::default().and_value(value)
    }

    /// Clears the value, so that applications use their defaults.
    pub fn clear() -> Self {
        Self(Map::from_iter([("updateValue".to_owned(), json!(true))]))
    }

    /// Locks the feature.
    pub fn lock() -> Self {
        Self::default().with_lock(true)
    }

    /// Unlocks the feature.
    pub fn unlock() -> Self {
        Self::default().with_lock(false)
    }

    /// Also sets the value. Unlock a locked feature in the same update to do so.
    #[must_use]
    pub fn and_value(mut self, value: impl Into<Value>) -> Self {
        let value = match value.into() {
            // FeatureHub reads the value as text
            value @ (Value::Object(_) | Value::Array(_)) => Value::String(value.to_string()),
            value => value,
        };
        self.0.insert("value".into(), value);
        self
    }

    /// Also locks or unlocks the feature.
    #[must_use]
    pub fn with_lock(mut self, lock: bool) -> Self {
        self.0.insert("lock".into(), lock.into());
        self
    }
}

/// What came of an update.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateOutcome {
    /// Accepted. It reaches applications a little later.
    Applied,
    /// The feature already was like that.
    Unchanged,
    /// The value is not valid for the feature's type, or there was nothing to do.
    Invalid,
    /// The API key does not have permission to make the change.
    Forbidden,
    /// There is no such API key, environment or feature.
    NotFound,
    /// The feature is locked, or it is a flag whose value cannot be cleared.
    NotPossible,
    /// Updates are blocked for now.
    Unavailable {
        /// How long the server asked you to wait.
        retry_after: Option<Duration>,
    },
    /// Anything else: another status, a network error or a timeout.
    Failed(String),
}

/// The result of an update.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct UpdateResult {
    /// What came of it.
    pub outcome: UpdateOutcome,
    /// The HTTP status, if there was a response.
    pub status: Option<u16>,
}

impl UpdateResult {
    /// Whether the feature is now as asked.
    pub fn is_success(&self) -> bool {
        matches!(self.outcome, UpdateOutcome::Applied | UpdateOutcome::Unchanged)
    }
}

/// Changes features, for tests and test tools. The API key's service account needs permission to change them.
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use featurehub_openfeature::{FeatureUpdate, FeatureUpdater};
///
/// let updater = FeatureUpdater::new("https://edge.example.com", "default/environment/key*secret")?;
/// let result = updater.update("page-size", &FeatureUpdate::value(50).with_lock(false)).await;
/// assert!(result.is_success());
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct FeatureUpdater {
    client: reqwest::Client,
    url: EdgeUrl,
    api_key: String,
    headers: HeaderMap,
    timeout: Duration,
}

/// Without the URL, API key and headers, as an application's own error can hold it and be logged.
impl std::fmt::Debug for FeatureUpdater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeatureUpdater").field("timeout", &self.timeout).finish_non_exhaustive()
    }
}

impl FeatureUpdater {
    /// An updater for the environment of an API key, of either kind.
    pub fn new(host: &str, api_key: &str) -> Result<Self, ConfigError> {
        check_url("host", host)?;
        let updater = Self {
            client: new_http_client()?,
            url: EdgeUrl::new(host),
            api_key: api_key.to_owned(),
            headers: HeaderMap::new(),
            timeout: DEFAULT_TIMEOUT,
        };
        updater.with_headers(&[])
    }

    /// Headers for every request, instead of any given before.
    pub fn with_headers(mut self, headers: &[(String, String)]) -> Result<Self, ConfigError> {
        self.headers = header_map(headers)?;
        self.headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok(self)
    }

    /// How long an update may take: 3 seconds by default.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The HTTP client to use.
    #[must_use]
    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    /// Updates a feature. It is never tried again: that is your choice.
    pub async fn update(&self, feature_key: &str, update: &FeatureUpdate) -> UpdateResult {
        let request = self
            .client
            .put(self.url.update(&self.api_key, feature_key))
            .headers(self.headers.clone())
            .timeout(self.timeout)
            .body(Value::Object(update.0.clone()).to_string());
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return UpdateResult { outcome: UpdateOutcome::Failed(describe(error)), status: None }
            }
        };
        let status = response.status().as_u16();
        let outcome = match status {
            200 | 201 => UpdateOutcome::Applied,
            202 => UpdateOutcome::Unchanged,
            400 => UpdateOutcome::Invalid,
            403 => UpdateOutcome::Forbidden,
            404 => UpdateOutcome::NotFound,
            412 => UpdateOutcome::NotPossible,
            503 => {
                let after = response.headers().get(RETRY_AFTER).and_then(|after| after.to_str().ok());
                UpdateOutcome::Unavailable { retry_after: after.and_then(parse_retry_after) }
            }
            _ => UpdateOutcome::Failed(format!("FeatureHub answered {status}")),
        };
        UpdateResult { outcome, status: Some(status) }
    }
}

/// Seconds, or an HTTP date.
fn parse_retry_after(text: &str) -> Option<Duration> {
    if let Ok(seconds) = text.trim().parse() {
        return Some(Duration::from_secs(seconds));
    }
    let at = OffsetDateTime::parse(text.trim(), &Rfc2822).ok()?;
    Some(Duration::try_from(at - OffsetDateTime::now_utc()).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_is_seconds_or_a_date() {
        assert_eq!(parse_retry_after("120"), Some(Duration::from_secs(120)));
        assert_eq!(parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"), Some(Duration::ZERO));
        assert_eq!(parse_retry_after("soon"), None);
    }
}
