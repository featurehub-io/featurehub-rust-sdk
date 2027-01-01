//! Feature stores: features from somewhere other than the connection (feature-store.yaml).

use std::sync::Arc;

use async_trait::async_trait;

use crate::repository::FeatureRepository;

/// The environment id where the API key does not name one: the same as the other SDKs'.
const NO_ENVIRONMENT: &str = "3ea0f571-c153-48bf-9543-df76c6f9ca50";

/// What a store is attached to.
#[derive(Clone)]
#[non_exhaustive]
pub struct StoreTarget {
    /// The repository to load features into, and to follow.
    pub repository: Arc<FeatureRepository>,
    /// The FeatureHub Edge URL, if there is a connection to FeatureHub.
    pub host: Option<String>,
    /// The FeatureHub API key, if there is a connection to FeatureHub.
    pub api_key: Option<String>,
    /// Your own server's features URL, if the features come from there.
    pub features_url: Option<String>,
    /// Whether the features are evaluated for one context before they arrive, so must not be shared.
    pub sends_context: bool,
}

impl StoreTarget {
    /// The environment the API key names.
    pub fn environment_id(&self) -> &str {
        environment_id(self.api_key.as_deref())
    }
}

/// The middle of `portfolio/environment/key`, or the start of `environment/key`.
fn environment_id(api_key: Option<&str>) -> &str {
    let parts: Vec<&str> = api_key.unwrap_or_default().split('/').collect();
    match parts[..] {
        [_, environment, _] | [environment, _] => environment,
        _ => NO_ENVIRONMENT,
    }
}

/// Supplies features from somewhere else, and may keep a copy of those that arrive.
#[async_trait]
pub trait FeatureStore: Send + Sync + 'static {
    /// Gives the repository any features the store holds, with
    /// [`set_features`](FeatureRepository::set_features) and [`Source::Store`](crate::Source::Store); then, if it
    /// keeps a copy, [subscribes](FeatureRepository::subscribe) to follow the updates that are not its own.
    ///
    /// Whatever a store supplies is taken to be the current context's. If the target
    /// [sends the context](StoreTarget::sends_context), only supply features stored for the one that
    /// [`context_header`](FeatureRepository::context_header) gives. The user's own context, such as their plan, can
    /// change before they are loaded, so take a [`receiver`](FeatureRepository::receiver) first, load those of
    /// [its context](crate::ContextReceiver::context_header), and give them to it, with this store as its
    /// [source](crate::ContextReceiver::with_source): they are ignored if the context has changed.
    ///
    /// The connection is made once every store has attached, or [`wait_for_ready`] has passed. So do not wait here for
    /// another thread that reads a flag or changes the user's context: it may be waiting for that connection.
    ///
    /// [`wait_for_ready`]: crate::FeatureHubProviderBuilder::wait_for_ready
    ///
    /// If it fails, that is logged and the provider carries on without the store.
    async fn attach(&self, target: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Stops following updates, and releases what the store holds. Only called if the store attached: one that refused may
    /// be another provider's.
    fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_ids() {
        assert_eq!(environment_id(Some("default/a1b2c3/key*secret")), "a1b2c3");
        assert_eq!(environment_id(Some("a1b2c3/key")), "a1b2c3");
        assert_eq!(environment_id(Some("nonsense")), NO_ENVIRONMENT);
        assert_eq!(environment_id(None), NO_ENVIRONMENT);
    }
}
