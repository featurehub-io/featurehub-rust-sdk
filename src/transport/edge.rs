//! Requests to FeatureHub Edge (featurehub-protocol.yaml `featurehub_edge`).

use crate::context::context_sha;
use crate::js::{encode_query, encode_uri_component, parameter_name, sendable_query};
use crate::repository::SourceContext;

/// The protocol generation. It is not this SDK's version, and is the same for every SDK that speaks it.
const SDK_VERSION: &str = "2";
pub(crate) const CONTEXT_HEADER: &str = "x-featurehub";

/// Splits a URL, without its fragment, into what is before its query and the query's parameters, each as it is
/// sent. Leaves out those with a name that is not `kept`.
pub(crate) fn split_url(url: &str, kept: impl Fn(&str) -> bool) -> (&str, Vec<String>) {
    let url = url.split('#').next().unwrap_or_default();
    let (base, query) = url.split_once('?').unwrap_or((url, ""));
    let query = sendable_query(query);
    let parameters = query.split('&').filter(|part| !part.is_empty() && kept(&parameter_name(part)));
    (base, parameters.map(Into::into).collect())
}

/// Edge's URL (featurehub-protocol.yaml `featurehub_edge.request_url`). A CDN keys on the URL as it is sent, so every
/// SDK builds the same one: its base without trailing slashes or `/features`, and any query it carries without the
/// SDK's own parameters.
#[derive(Clone, Debug)]
pub(crate) struct EdgeUrl {
    base: String,
    query: Vec<String>,
}

impl EdgeUrl {
    pub(crate) fn new(host: &str) -> Self {
        let own = ["apiKey", "contextSha", "sdk_version", "xfeaturehub"];
        let (base, query) = split_url(host, |name| !own.contains(&name));
        let base = base.trim_end_matches('/');
        // after the scheme, as a server can be called "features"
        let path = base.split_once("://").map_or(base, |(_, path)| path);
        let base = if path.ends_with("/features") {
            base.trim_end_matches("features").trim_end_matches('/')
        } else {
            base
        };
        Self { base: base.to_owned(), query }
    }

    fn url(&self, path: &str, parameters: Vec<String>) -> String {
        let query: Vec<String> = self.query.iter().cloned().chain(parameters).collect();
        let separator = if query.is_empty() { "" } else { "?" };
        format!("{}{path}{separator}{}", self.base, query.join("&"))
    }

    pub(crate) fn polling(&self, api_key: &str, context: &SourceContext) -> String {
        let mut parameters = vec![format!("apiKey={}", encode_query(api_key))];
        parameters.extend(version_parameters(context));
        self.url("/features", parameters)
    }

    pub(crate) fn streaming(&self, api_key: &str, context: &SourceContext) -> String {
        self.url(&format!("/features/{api_key}"), version_parameters(context))
    }

    pub(crate) fn update(&self, api_key: &str, feature_key: &str) -> String {
        self.url(&format!("/features/{api_key}/{}", encode_uri_component(feature_key)), Vec::new())
    }
}

/// In this order, as caches in front of Edge see the URL as it is sent.
fn version_parameters(context: &SourceContext) -> Vec<String> {
    vec![format!("contextSha={}", context_sha(&context.header)), format!("sdk_version={SDK_VERSION}")]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_keep_the_hosts_query_first_and_the_sdks_parameters_in_order() {
        let none = SourceContext::default();
        let fred = SourceContext { header: "country=nz,userkey=fred".into(), ..Default::default() };
        let host = EdgeUrl::new("https://edge.example.com/base/?tenant=omu&sdk_version=9&apiKey=x");
        assert_eq!(
            host.polling("default/ling/orm*kwong", &none),
            "https://edge.example.com/base/features?tenant=omu&apiKey=default%2Fling%2Form*kwong&contextSha=0&sdk_version=2"
        );
        assert_eq!(
            EdgeUrl::new("https://edge.example.com").streaming("default/ling/orm", &fred),
            "https://edge.example.com/features/default/ling/orm?contextSha=bbaf44b81bc349603f38ece814e9b741fea50e58990db3bd24988ee69eec0603&sdk_version=2"
        );
        assert_eq!(
            host.update("default/ling/orm*kwong", "kwong pastry"),
            "https://edge.example.com/base/features/default/ling/orm*kwong/kwong%20pastry?tenant=omu"
        );
    }
}
