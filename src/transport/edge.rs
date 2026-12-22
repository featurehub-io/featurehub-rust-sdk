//! Requests to FeatureHub Edge (featurehub-protocol.yaml `featurehub_edge`).

use crate::context::context_sha;
use crate::js::{decode_query_component, encode_uri_component};
use crate::repository::SourceContext;

/// The protocol generation. It is not this SDK's version, and is the same for every SDK that speaks it.
const SDK_VERSION: &str = "2";
pub(crate) const CONTEXT_HEADER: &str = "x-featurehub";

/// Edge's URL: its base without a trailing slash, and any query string it carries, without the SDK's own parameters.
#[derive(Clone, Debug)]
pub(crate) struct EdgeUrl {
    base: String,
    query: Vec<String>,
}

impl EdgeUrl {
    pub(crate) fn new(host: &str) -> Self {
        let (base, query) = host.split_once('?').unwrap_or((host, ""));
        let own = ["apiKey", "contextSha", "sdk_version", "xfeaturehub"];
        let is_own = |part: &str| {
            let name = part.split('=').next().unwrap_or_default();
            own.contains(&decode_query_component(name).as_str())
        };
        Self {
            base: base.trim_end_matches('/').to_owned(),
            query: query
                .split('&')
                .filter(|part| !part.is_empty() && !is_own(part))
                .map(Into::into)
                .collect(),
        }
    }

    fn url(&self, path: &str, parameters: Vec<String>) -> String {
        let query: Vec<String> = self.query.iter().cloned().chain(parameters).collect();
        let separator = if query.is_empty() { "" } else { "?" };
        format!("{}{path}{separator}{}", self.base, query.join("&"))
    }

    pub(crate) fn polling(&self, api_key: &str, context: &SourceContext) -> String {
        let mut parameters = vec![format!("apiKey={}", encode_uri_component(api_key))];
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
