//! The feature JSON (featurehub-protocol.yaml `encoding`).

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

/// A feature's type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum FeatureType {
    /// A flag: on or off.
    Boolean,
    /// A string.
    String,
    /// A number.
    Number,
    /// JSON text.
    Json,
}

impl fmt::Display for FeatureType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Boolean => "BOOLEAN",
            Self::String => "STRING",
            Self::Number => "NUMBER",
            Self::Json => "JSON",
        })
    }
}

/// One feature, as FeatureHub delivers it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FeatureState {
    /// The feature value's id: unique, and part of the percentage rollout's hash.
    pub id: String,
    /// The key code uses.
    pub key: String,
    /// Whether it is locked in its environment.
    #[serde(rename = "l", default, deserialize_with = "or_default")]
    pub locked: bool,
    /// Increases whenever the feature changes.
    #[serde(deserialize_with = "truncated")]
    pub version: i64,
    /// Its type.
    #[serde(rename = "type")]
    pub feature_type: FeatureType,
    /// Its value; null for none. A JSON feature's is JSON text.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub value: Value,
    /// The id of the strategy that supplied the value, if its source evaluated it.
    #[serde(rename = "v", default, skip_serializing_if = "Option::is_none")]
    pub strategy_id: Option<String>,
    /// Its properties.
    #[serde(rename = "fp", default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<BTreeMap<String, String>>,
    /// Its environment, if known.
    #[serde(rename = "environmentId", default, skip_serializing_if = "Option::is_none")]
    pub environment_id: Option<String>,
    /// The rollout strategies to evaluate here, in order.
    #[serde(default, deserialize_with = "or_default", skip_serializing_if = "Vec::is_empty")]
    pub strategies: Vec<RolloutStrategy>,
    /// Properties this SDK does not know, kept as they were.
    #[serde(flatten)]
    pub other: Map<String, Value>,
}

impl FeatureState {
    /// A feature with no value.
    pub fn new(
        id: impl Into<String>,
        key: impl Into<String>,
        version: i64,
        feature_type: FeatureType,
    ) -> Self {
        Self {
            id: id.into(),
            key: key.into(),
            locked: false,
            version,
            feature_type,
            value: Value::Null,
            strategy_id: None,
            properties: None,
            environment_id: None,
            strategies: Vec::new(),
            other: Map::new(),
        }
    }

    /// The feature with this value.
    #[must_use]
    pub fn with_value(mut self, value: impl Into<Value>) -> Self {
        self.value = value.into();
        self
    }

    /// Same version, value, lock, strategy, id, key, type and strategies: not a change.
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        self.version == other.version
            && self.value == other.value
            && self.locked == other.locked
            && self.strategy_id == other.strategy_id
            && self.id == other.id
            && self.key == other.key
            && self.feature_type == other.feature_type
            && self.strategies == other.strategies
    }
}

/// A rollout strategy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RolloutStrategy {
    /// Its id: the OpenFeature variant when it matches.
    pub id: String,
    /// The value it gives; null for none.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub value: Value,
    /// Its share of users, out of 1,000,000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percentage: Option<i64>,
    /// The attributes that place a user, instead of the session or user key.
    #[serde(
        rename = "percentageAttributes",
        default,
        deserialize_with = "or_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub percentage_attributes: Vec<String>,
    /// The attributes that must all match.
    #[serde(default, deserialize_with = "or_default")]
    pub attributes: Vec<StrategyAttribute>,
    /// Properties this SDK does not know, kept as they were.
    #[serde(flatten)]
    pub other: Map<String, Value>,
}

/// A condition on one attribute of the context.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StrategyAttribute {
    /// `EQUALS`, `INCLUDES`, ... One this SDK does not know never matches.
    #[serde(default, deserialize_with = "text")]
    pub conditional: String,
    /// The context attribute.
    #[serde(rename = "fieldName", default, deserialize_with = "or_default")]
    pub field_name: String,
    /// The values to compare with.
    #[serde(default, deserialize_with = "or_default")]
    pub values: Vec<Value>,
    /// `STRING`, `NUMBER`, ... One this SDK does not know never matches.
    #[serde(rename = "type", default, deserialize_with = "text")]
    pub field_type: String,
    /// Properties this SDK does not know, kept as they were.
    #[serde(flatten)]
    pub other: Map<String, Value>,
}

/// Null means the default, as absence does.
fn or_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    deserializer: D,
) -> Result<T, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// Text, or none for anything else: one attribute this SDK cannot read must not lose the whole feature.
fn text<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(Value::deserialize(deserializer)?.as_str().unwrap_or_default().to_owned())
}

/// Why a feature could not be read, without what was there instead: serde quotes it, and an error page can repeat the
/// request's URL, which can hold an API key or the user's context.
pub(crate) fn why_invalid(error: &serde_json::Error) -> String {
    let text = error.to_string();
    match text.rsplit_once(", expected ") {
        _ if text.starts_with("missing field") => text,
        Some((_, expected)) => format!("something in it is not {expected}"),
        None => "something in it is not valid".into(),
    }
}

/// Any JSON number, truncated to an integer.
fn truncated<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
    let number = serde_json::Number::deserialize(deserializer)?;
    number
        .as_i64()
        .or_else(|| number.as_f64().map(|n| n as i64))
        .ok_or_else(|| serde::de::Error::custom("version is not a number"))
}

/// The input of the features' SHA: `id:version`, sorted by id, joined with `|`.
pub(crate) fn features_sha_input<'f>(features: impl Iterator<Item = &'f FeatureState>) -> String {
    let mut features: Vec<&FeatureState> = features.collect();
    features.sort_by(|a, b| crate::js::compare_strings(&a.id, &b.id));
    let parts: Vec<String> = features.iter().map(|f| format!("{}:{}", f.id, f.version)).collect();
    parts.join("|")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn strategy_fields_may_be_null_or_absent() {
        for strategy in [
            json!({"id": "chago"}),
            json!({"id": "chago", "attributes": null, "percentageAttributes": null, "percentage": null}),
            json!({"id": "chago", "attributes": [{"conditional": "EQUALS", "fieldName": "shop", "type": "STRING", "values": null}]}),
        ] {
            let feature: FeatureState = serde_json::from_value(json!({
                "id": "fv", "key": "kwong-pastry", "l": null, "version": 2.9, "type": "STRING", "strategies": [strategy],
            }))
            .unwrap();
            assert_eq!(feature.version, 2);
            assert!(!feature.locked);
            assert_eq!(feature.strategies[0].id, "chago");
        }
    }

    #[test]
    fn a_feature_needs_a_version_and_a_type() {
        for feature in [
            json!({"id": "fv", "key": "tofu", "type": "STRING"}),
            json!({"id": "fv", "key": "tofu", "type": "STRING", "version": null}),
            json!({"id": "fv", "key": "tofu", "version": 1}),
            json!({"id": "fv", "key": "tofu", "version": 1, "type": null}),
        ] {
            assert!(serde_json::from_value::<FeatureState>(feature).is_err());
        }
    }

    #[test]
    fn why_a_feature_is_invalid_does_not_say_what_was_there() {
        let why = |feature| why_invalid(&serde_json::from_value::<FeatureState>(feature).unwrap_err());
        assert!(why(json!({"id": "fv", "key": "tofu", "type": "STRING"})).contains("missing field `version`"));
        assert_eq!(why(json!("char-siu, expected char-siu")), "something in it is not struct FeatureState");
        for hidden in [
            json!({"id": "fv", "key": "tofu", "type": "char-siu", "version": 1}),
            json!({"id": "fv", "key": "tofu", "type": "STRING", "version": "char-siu"}),
        ] {
            assert!(!why(hidden).contains("char-siu"));
        }
    }

    #[test]
    fn sha_vectors() {
        let sha = |features: &[(&str, i64)]| {
            let features: Vec<FeatureState> = features
                .iter()
                .map(|(id, version)| FeatureState::new(*id, *id, *version, FeatureType::String))
                .collect();
            crate::js::sha256_hex(&features_sha_input(features.iter()))
        };
        assert_eq!(sha(&[]), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        assert_eq!(sha(&[("only", 0)]), "03a55f20ac287349c236160cf813e321e0084e7c2cdef7cabf43374a85a971a8");
        assert_eq!(
            sha(&[
                ("f3c1a2b4-1d2e-4c5b-9a8b-7c6d5e4f3a2b", 3),
                ("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", 12),
                ("a0000000-0000-4000-8000-000000000000", 1),
            ]),
            "ffef4b48076b58be67b0abe8baa76b13915242208613701a2d3a8328e3eb4ef1"
        );
        assert_eq!(
            sha(&[("f1", 2), ("f2", 1)]),
            "90efe21f27585227b23a9782d8aabd8b5139cda839df1a0b8b60fe4c6673c9fd"
        );
    }
}
