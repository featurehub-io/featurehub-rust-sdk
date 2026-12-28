//! Flags from a local YAML file, for development and tests (feature-store.yaml `yaml`).

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use serde_json::{Map, Value};

use crate::interceptor::ValueInterceptor;
use crate::js;
use crate::model::{FeatureState, FeatureType};
use crate::repository::Source;
use crate::store::{FeatureStore, StoreTarget};
use crate::strategy::matchers::parse_bool;

const SOURCE: Source = Source::Store("local-yaml-store");
const CHECK_INTERVAL: Duration = Duration::from_millis(500);

/// The file named by `FEATUREHUB_LOCAL_YAML`, or else `featurehub-features.yaml` in the current directory.
fn default_path() -> PathBuf {
    let named = std::env::var("FEATUREHUB_LOCAL_YAML").ok();
    let named = named.as_deref().map(str::trim).filter(|name| !name.is_empty());
    named.unwrap_or("featurehub-features.yaml").into()
}

/// The file's `flagValues`. A file that cannot be read has none.
fn read(path: &Path) -> Map<String, Value> {
    let read = || {
        let text = std::fs::read_to_string(path).map_err(|error| error.kind().to_string())?;
        parse(&text)
    };
    read().unwrap_or_else(|error| {
        log::warn!("no flags were read from {}: {error}", path.display());
        Map::new()
    })
}

/// Where the file is wrong, without the parser's message, which can quote it (`request_url.in_logs`).
fn why_unreadable(error: &serde_yaml_ng::Error) -> String {
    match error.location() {
        Some(at) => format!("it is not valid YAML at line {}", at.line()),
        None => "it is not valid YAML".into(),
    }
}

fn parse(text: &str) -> Result<Map<String, Value>, String> {
    let document: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(text).map_err(|error| why_unreadable(&error))?;
    match document.get("flagValues").map(to_json) {
        Some(Value::Object(values)) => Ok(values),
        _ => Err("it has no flagValues map".into()),
    }
}

fn to_json(value: &serde_yaml_ng::Value) -> Value {
    use serde_yaml_ng::Value as Yaml;
    match value {
        Yaml::Null => Value::Null,
        Yaml::Bool(b) => Value::Bool(*b),
        Yaml::String(s) => Value::String(s.clone()),
        Yaml::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(n), ..) => n.into(),
            (_, Some(n), _) => n.into(),
            // as JavaScript reads it, 1.0 is 1
            (.., Some(n)) if n.fract() == 0.0 && n.abs() < 9e15 => (n as i64).into(),
            (.., n) => n.into(),
        },
        Yaml::Sequence(values) => values.iter().map(to_json).collect(),
        Yaml::Mapping(entries) => entries
            .iter()
            .filter_map(|(key, value)| Some((js::json_to_string(&to_json(key))?, to_json(value))))
            .collect(),
        Yaml::Tagged(tagged) => to_json(&tagged.value),
    }
}

/// Supplies the flags in a YAML file, so that they exist without FeatureHub. Pair it with a
/// [`LocalYamlInterceptor`] for the same file to pick up edits as you make them.
///
/// ```yaml
/// flagValues:
///   checkout-title: Pay now
///   dark-mode: true
///   page-size: 20
///   checkout-config: {currency: NZD}
/// ```
///
/// When FeatureHub's features arrive, they replace the file's. If they have already, the file's are not used.
#[derive(Clone, Debug)]
pub struct LocalYamlStore {
    path: PathBuf,
}

impl LocalYamlStore {
    /// Reads the file named by the `FEATUREHUB_LOCAL_YAML` environment variable, or else `featurehub-features.yaml`
    /// in the current directory.
    pub fn new() -> Self {
        Self::with_file(default_path())
    }

    /// Reads this file.
    pub fn with_file(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

impl Default for LocalYamlStore {
    fn default() -> Self {
        Self::new()
    }
}

fn feature_of(key: &str, value: &Value, environment_id: &str) -> FeatureState {
    let (feature_type, value) = match value {
        Value::Null => (FeatureType::String, Value::Null),
        Value::Bool(_) => (FeatureType::Boolean, value.clone()),
        Value::Number(_) => (FeatureType::Number, value.clone()),
        Value::String(text) => match parse_bool(text) {
            Some(flag) => (FeatureType::Boolean, flag.into()),
            None => (FeatureType::String, value.clone()),
        },
        Value::Array(_) | Value::Object(_) => (FeatureType::Json, value.to_string().into()),
    };
    let mut feature = FeatureState::new(&js::sha256_hex(key)[..8], key, 0, feature_type).with_value(value);
    feature.environment_id = Some(environment_id.to_owned());
    feature
}

#[async_trait]
impl FeatureStore for LocalYamlStore {
    async fn attach(&self, target: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let environment_id = target.environment_id();
        let features =
            read(&self.path).iter().map(|(key, value)| feature_of(key, value, environment_id)).collect();
        // as a full set, it would remove every feature that is not in the file
        if !target.repository.set_features_before_the_source(features, SOURCE) {
            log::warn!("the flags in {} are not used: FeatureHub has sent its features", self.path.display());
        }
        Ok(())
    }
}

struct Loaded {
    values: Map<String, Value>,
    stamp: Option<(SystemTime, u64)>,
    checked: Instant,
}

/// Overrides features with the values in a YAML file, locked ones included. See [`LocalYamlStore`] for the file.
pub struct LocalYamlInterceptor {
    path: PathBuf,
    watch: bool,
    loaded: Mutex<Loaded>,
}

impl LocalYamlInterceptor {
    /// Reads the file named by the `FEATUREHUB_LOCAL_YAML` environment variable, or else `featurehub-features.yaml`
    /// in the current directory.
    pub fn new() -> Self {
        Self::with_file(default_path())
    }

    /// Reads this file.
    pub fn with_file(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let loaded = Loaded { stamp: stamp(&path), values: read(&path), checked: Instant::now() };
        Self { path, watch: false, loaded: Mutex::new(loaded) }
    }

    /// Reads the file again when it changes. Changes are looked for as flags are resolved, at most twice a second.
    #[must_use]
    pub fn watch_for_changes(mut self) -> Self {
        self.watch = true;
        self
    }
}

impl Default for LocalYamlInterceptor {
    fn default() -> Self {
        Self::new()
    }
}

fn stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let metadata = std::fs::metadata(path).ok().filter(std::fs::Metadata::is_file)?;
    Some((metadata.modified().ok()?, metadata.len()))
}

impl ValueInterceptor for LocalYamlInterceptor {
    fn intercept(&self, feature: &FeatureState) -> Option<Value> {
        let mut loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        if self.watch && loaded.checked.elapsed() >= CHECK_INTERVAL {
            loaded.checked = Instant::now();
            let now = stamp(&self.path);
            if now != loaded.stamp {
                loaded.stamp = now;
                loaded.values = read(&self.path);
            }
        }
        loaded.values.get(&feature.key).map(|value| convert(value, feature.feature_type))
    }
}

/// The file's value as a feature's type; null for no value.
fn convert(value: &Value, feature_type: FeatureType) -> Value {
    match (feature_type, value) {
        (FeatureType::Boolean, Value::Bool(_)) => value.clone(),
        (FeatureType::Boolean, Value::String(text)) => (parse_bool(text) == Some(true)).into(),
        (FeatureType::Boolean, _) => false.into(),
        (_, Value::Null) => Value::Null,
        (FeatureType::Number, Value::Number(_)) => value.clone(),
        (FeatureType::Number, Value::String(text)) => js::strict_number(text).into(),
        (FeatureType::Number, _) | (FeatureType::String, Value::Array(_) | Value::Object(_)) => Value::Null,
        (FeatureType::String, value) => js::json_to_string(value).into(),
        (FeatureType::Json, Value::String(_)) => value.clone(),
        (FeatureType::Json, value) => value.to_string().into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn features_take_their_type_from_the_value() {
        let values = parse(
            "flagValues:\n  kwong-pastry: mango\n  keep-silent: \"TRUE\"\n  always-wonder: 42.0\n  ling-orm: {shop: \"omu&co\"}\n  chago: ~\n",
        )
        .unwrap();
        let of = |key: &str| {
            let feature = feature_of(key, &values[key], "ling");
            (feature.id, feature.feature_type, feature.value)
        };
        assert_eq!(of("kwong-pastry"), ("51a62218".into(), FeatureType::String, json!("mango")));
        assert_eq!(of("keep-silent").2, json!(true));
        assert_eq!((of("always-wonder").1, of("always-wonder").2), (FeatureType::Number, json!(42)));
        assert_eq!((of("ling-orm").1, of("ling-orm").2), (FeatureType::Json, json!("{\"shop\":\"omu&co\"}")));
        assert_eq!((of("chago").1, of("chago").2), (FeatureType::String, Value::Null));
        for (key, id) in [("my-feature", "fe6e9d24"), ("alpha", "8ed3f6ad")] {
            assert_eq!(feature_of(key, &Value::Null, "ling").id, id);
        }
        for invalid in ["", "flagValues: 3", "other: {}", "flagValues: ["] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn overrides_are_converted_to_the_features_type() {
        use FeatureType::{Boolean, Json, Number, String};
        for (feature_type, value, expected) in [
            (Boolean, json!("True"), json!(true)),
            (Boolean, json!("yes"), json!(false)),
            (Boolean, json!(null), json!(false)),
            (Number, json!("99"), json!(99.0)),
            (Number, json!("tofu"), json!(null)),
            (Number, json!(true), json!(null)),
            (String, json!(4), json!("4")),
            (String, json!(true), json!("true")),
            (String, json!([1]), json!(null)),
            (Json, json!("{}"), json!("{}")),
            (Json, json!({"shop": 1}), json!("{\"shop\":1}")),
            (Json, json!(null), json!(null)),
        ] {
            assert_eq!(convert(&value, feature_type), expected, "{value} as {feature_type}");
        }
    }
}
