//! Serving your own clients the features this process holds (feature-snapshot-protocol.yaml `server`).

use std::collections::BTreeMap;
use std::fmt;

use serde::Serialize;

use crate::context::{header_of, Attribute, FeatureContext, InvalidContext, Scalar};
use crate::js::{decode_query_component, sha256_hex};
use crate::model::{features_sha_input, FeatureState};
use crate::repository::Features;
use crate::resolution::evaluate;

/// The features for one request, ready to be sent as JSON.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[non_exhaustive]
pub struct FeatureSnapshot {
    /// Identifies the features, their versions, and the context they were evaluated for.
    pub sha: String,
    /// The features.
    pub features: Vec<FeatureState>,
}

impl FeatureSnapshot {
    /// The `ETag` header to send with it.
    pub fn etag(&self) -> String {
        format!("\"{}\"", self.sha)
    }
}

/// Why there is no snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SnapshotError {
    /// No features have arrived yet, or they were evaluated for this process's own context, so are no use to another:
    /// a snapshot server needs a client-evaluated API key. Answer 503.
    NotReady,
    /// The context cannot be used. Answer 400.
    InvalidContext(InvalidContext),
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotReady => f.write_str("there are no features to serve"),
            Self::InvalidContext(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for SnapshotError {}

/// An HTTP response, for whichever server you use.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SnapshotResponse {
    /// The status code.
    pub status: u16,
    /// The headers.
    pub headers: Vec<(&'static str, String)>,
    /// The body.
    pub body: String,
}

/// The form of a snapshot, and the context it is for.
pub(crate) struct Form<'c> {
    context: &'c FeatureContext,
    /// Features as they were delivered, rather than evaluated.
    as_delivered: bool,
}

impl<'c> Form<'c> {
    /// Strategies are only ever included without a context.
    pub(crate) fn new(context: &'c FeatureContext, include_strategies: bool) -> Self {
        Self { context, as_delivered: include_strategies && context.iter().next().is_none() }
    }

    fn sha(&self, features: &Features) -> String {
        let header = header_of(&self.context.wire());
        let mut input = format!(
            "{}|sendContext={}",
            features_sha_input(features.values().map(AsRef::as_ref)),
            !self.as_delivered
        );
        if !header.is_empty() {
            input.push('|');
            input.push_str(&header);
        }
        sha256_hex(&input)
    }

    pub(crate) fn snapshot(&self, features: &Features) -> FeatureSnapshot {
        let mut served: Vec<FeatureState> = features
            .values()
            .map(|feature| {
                let mut served = (**feature).clone();
                if !self.as_delivered {
                    if let Some(evaluation) = evaluate(features, &feature.key, self.context, None) {
                        served.value = evaluation.value;
                        served.strategy_id = evaluation.strategy_id;
                    }
                    served.strategies.clear();
                }
                served
            })
            .collect();
        served.sort_by(|a, b| a.key.cmp(&b.key));
        FeatureSnapshot { sha: self.sha(features), features: served }
    }

    /// Answers a request. The ETag is checked first, as it needs nothing evaluated.
    pub(crate) fn respond(&self, features: &Features, if_none_match: Option<&str>) -> SnapshotResponse {
        let etag = format!("\"{}\"", self.sha(features));
        let mut headers = vec![("ETag", etag.clone()), ("Cache-Control", "no-cache".to_owned())];
        if if_none_match.is_some_and(|tags| matches_etag(tags, &etag)) {
            return SnapshotResponse { status: 304, headers, body: String::new() };
        }
        headers.push(("Content-Type", "application/json".to_owned()));
        match serde_json::to_string(&self.snapshot(features)) {
            Ok(body) => SnapshotResponse { status: 200, headers, body },
            Err(error) => plain(500, &error.to_string()),
        }
    }
}

pub(crate) fn plain(status: u16, message: &str) -> SnapshotResponse {
    SnapshotResponse {
        status,
        headers: vec![("Content-Type", "text/plain; charset=utf-8".to_owned())],
        body: message.to_owned(),
    }
}

fn matches_etag(tags: &str, etag: &str) -> bool {
    tags.split(',').map(str::trim).any(|tag| tag == "*" || tag.strip_prefix("W/").unwrap_or(tag) == etag)
}

/// The context in a query string: a name given more than once is a list.
pub(crate) fn context_of_query(query: &str) -> FeatureContext {
    let mut parameters: BTreeMap<String, Vec<Scalar>> = BTreeMap::new();
    for part in query.split('&').filter(|part| !part.is_empty()) {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        let value = Scalar::String(decode_query_component(value));
        parameters.entry(decode_query_component(name)).or_default().push(value);
    }
    let mut context = FeatureContext::default();
    for (name, mut values) in parameters {
        let attribute = match values.pop() {
            Some(value) if values.is_empty() => Attribute::One(value),
            last => {
                values.extend(last);
                Attribute::List(values)
            }
        };
        context.insert(&name, attribute);
    }
    context
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::tests::from_json;
    use crate::model::FeatureType;
    use serde_json::{json, Value};
    use std::sync::Arc;

    #[test]
    fn sha_vectors() {
        let two: Features = Arc::new(
            [("f1", 2), ("f2", 1)]
                .map(|(id, version)| {
                    (id.to_owned(), Arc::new(FeatureState::new(id, id, version, FeatureType::String)))
                })
                .into(),
        );
        let none = Features::default();
        for (features, context, include_strategies, sha) in [
            (&two, json!({}), false, "2eb34db18f7d62cee6c8dd3aa234034598a667982b8d9831bee7bba2c4c33852"),
            (&two, json!({}), true, "e17b012d96433267fa3dc02316845226adbdb7d82bcb69f987617f178be3f482"),
            (
                &two,
                json!({"country": "nz"}),
                true,
                "5da6ce2616ad4cb03d94d3308a7557f2805d2de9624a63985ab267e449641876",
            ),
            (
                &two,
                json!({"userkey": "fred", "country": "nz"}),
                false,
                "cb242c4861543ab43fff289ca2bb66b28e379bea6498e139b4f31b76f28e3f25",
            ),
            (
                &two,
                json!({"shop": ["a&b", "c d"]}),
                false,
                "24cccad437b2d0f6ec32a627612c0186aed1d5642522c8fcdc2ae607cc2394b4",
            ),
            (
                &two,
                json!({"city": "Zürich", "greeting": "สวัสดี"}),
                false,
                "c735f8a7f7147bdb607d0c7c84e837fbe5b586150a05a2bd24b84e715e4a7936",
            ),
            (
                &none,
                json!({"userkey": "fred"}),
                false,
                "fa72395ce672552717d0f1124c506bee7489dfc1b08e0e68c7a13bb19ed3687a",
            ),
            (&none, json!({}), false, "47b4f8c61e15e70436a1debf458dfa0a7d6450d96e8ab384e461f47a6addee8d"),
            (
                &two,
                json!({"userkey": "fred", "empty": [], "gone": null}),
                false,
                "75d6c29325aa18ac5255ca4b4d1513249d2d9dc74c5f494dc893884aa87def88",
            ),
        ] {
            assert_eq!(Form::new(&from_json(&context), include_strategies).sha(features), sha, "{context}");
        }
    }

    #[test]
    fn queries_become_contexts() {
        let context = context_of_query("targetingKey=fred&country=nz&tags=a+b&tags=c%26d&");
        assert_eq!(context, from_json(&json!({"userkey": "fred", "country": "nz", "tags": ["a b", "c&d"]})));
        assert_eq!(context_of_query(""), from_json(&Value::Object(Default::default())));
    }

    #[test]
    fn etags_match_weakly_and_in_lists() {
        for tags in ["\"a\"", "W/\"a\"", "\"b\", \"a\"", "*"] {
            assert!(matches_etag(tags, "\"a\""), "{tags}");
        }
        for tags in ["a", "\"b\"", "\"ab\"", ""] {
            assert!(!matches_etag(tags, "\"a\""), "{tags}");
        }
    }
}
