//! The snapshot client: features from your own server (feature-snapshot-protocol.yaml `client`).

use async_trait::async_trait;
use reqwest::header::{HeaderMap, ACCEPT, ETAG, IF_NONE_MATCH};
use serde_json::Value;

use super::edge::split_url;
use super::polling::{describe, etag_for, store_etag, Fetch, Fetched, StoredEtag};
use super::TransportTarget;
use crate::js::{encode_query, sendable_query};
use crate::model::{why_invalid, FeatureState};
use crate::repository::{FeatureRepository, Source, SourceContext};

pub(crate) struct SnapshotFetch {
    client: reqwest::Client,
    url: String,
    headers: HeaderMap,
    etag: StoredEtag,
}

impl SnapshotFetch {
    pub(crate) fn new(target: &TransportTarget, url: &str) -> Self {
        Self {
            client: target.http_client.clone(),
            url: url.to_owned(),
            headers: target.headers.clone(),
            etag: StoredEtag::default(),
        }
    }
}

/// The URL's own parameters, then the context's, which replace any of the same name, sorted by their encoded names
/// (feature-snapshot-protocol.yaml `client.request.url_construction`).
pub(crate) fn url_for(url: &str, context: &SourceContext) -> String {
    if context.attributes.is_empty() {
        let url = url.split('#').next().unwrap_or_default();
        return match url.split_once('?') {
            Some((base, query)) => format!("{base}?{}", sendable_query(query)),
            None => url.to_owned(),
        };
    }
    let (base, mut parameters) = split_url(url, |name| !context.attributes.contains_key(name));
    let mut attributes: Vec<_> =
        context.attributes.iter().map(|(name, values)| (encode_query(name), values)).collect();
    attributes.sort();
    for (name, values) in attributes {
        parameters.extend(values.iter().map(|value| format!("{name}={}", encode_query(value))));
    }
    format!("{base}?{}", parameters.join("&"))
}

/// A snapshot's features and sha: an object with `features`, or a bare list. Every feature must be valid.
fn decode(body: &[u8]) -> Result<(Vec<FeatureState>, Option<String>), String> {
    let mut body: Value = serde_json::from_slice(body).map_err(|error| format!("invalid JSON: {error}"))?;
    let (features, sha) = match &mut body {
        Value::Array(_) => (body, None),
        Value::Object(snapshot) => {
            let sha = snapshot.get("sha").and_then(Value::as_str).map(Into::into);
            (snapshot.remove("features").unwrap_or_default(), sha)
        }
        _ => return Err("the response is not a snapshot of features".into()),
    };
    if !features.is_array() {
        return Err("the snapshot's features are not a list".into());
    }
    let features = serde_json::from_value(features)
        .map_err(|error| format!("the snapshot has an invalid feature: {}", why_invalid(&error)))?;
    Ok((features, sha))
}

#[async_trait]
impl Fetch for SnapshotFetch {
    async fn fetch(
        &self,
        repository: &FeatureRepository,
        context: &SourceContext,
    ) -> Result<Fetched, String> {
        let mut request = self
            .client
            .get(url_for(&self.url, context))
            .header(ACCEPT, "application/json")
            .headers(self.headers.clone());
        let etag = etag_for(&self.etag, context.epoch);
        let conditional = etag.is_some();
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        let response = request.send().await.map_err(describe)?;

        let status = response.status();
        match status.as_u16() {
            200 => {}
            304 if conditional => return Ok(Fetched::Unchanged),
            // unlike FeatureHub, your own server may limit the rate of requests
            400..=428 | 430..=499 => {
                if !repository.connection_failed_at(Some(context.epoch)) {
                    return Ok(Fetched::Superseded);
                }
                log::error!("the features server rejected the request ({})", status.as_u16());
                return Ok(Fetched::Stopped);
            }
            _ => return Err(format!("the features server answered {}", status.as_u16())),
        }

        let etag = response.headers().get(ETAG).and_then(|etag| etag.to_str().ok()).map(String::from);
        let body = response.bytes().await.map_err(describe)?;
        let (features, sha) = decode(&body)?;
        if !repository.set_features_at(Some(context.epoch), features, Source::FeatureHub) {
            return Ok(Fetched::Superseded);
        }
        store_etag(&self.etag, context.epoch, etag.or_else(|| sha.map(|sha| format!("\"{sha}\""))));
        Ok(Fetched::Features { server_interval: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_context_joins_the_urls_own_parameters() {
        let attributes = [("userkey", vec!["fred"]), ("country", vec!["nz"]), ("tags", vec!["a", "b c"])]
            .map(|(name, values)| (name.to_owned(), values.into_iter().map(String::from).collect()));
        let context = SourceContext { attributes: attributes.into(), ..Default::default() };
        assert_eq!(
            url_for("https://my.app/api/features?app=web&country=au", &context),
            "https://my.app/api/features?app=web&country=nz&tags=a&tags=b%20c&userkey=fred"
        );
        assert_eq!(
            url_for("https://my.app/features?", &SourceContext::default()),
            "https://my.app/features?"
        );
    }

    #[test]
    fn decodes_snapshots_strictly() {
        let feature = r#"{"id":"fv","key":"tofu","version":1,"type":"STRING"}"#;
        assert!(decode(format!("[{feature}]").as_bytes()).unwrap().1.is_none());
        let (features, sha) =
            decode(format!(r#"{{"sha":"abc","features":[{feature}]}}"#).as_bytes()).unwrap();
        assert_eq!((features.len(), sha.as_deref()), (1, Some("abc")));
        for invalid in [
            "1",
            "null",
            "<html>",
            "{}",
            r#"{"features":{}}"#,
            r#"{"features":null}"#,
            r#"{"features":[{"id":"fv","key":"tofu","type":"STRING"}]}"#,
            r#"[{"id":"fv","key":"tofu","version":null,"type":"STRING"}]"#,
            r#"[{"id":"fv","key":"tofu","version":"5","type":"STRING"}]"#,
        ] {
            assert!(decode(invalid.as_bytes()).is_err(), "{invalid}");
        }
    }
}
