//! From a feature to an OpenFeature result (openfeature-resolution.yaml).

use std::sync::Arc;

use open_feature::provider::ResolutionDetails;
use open_feature::Value as OpenFeatureValue;
use open_feature::{EvaluationError, EvaluationErrorCode, EvaluationReason, FlagMetadata, StructValue};
use serde_json::Value;

use crate::context::FeatureContext;
use crate::interceptor::Interceptors;
use crate::js;
use crate::model::{FeatureState, FeatureType};
use crate::repository::Features;
use crate::strategy::find_match;

/// The [`EvaluationErrorCode::General`] message of a feature that has no value set.
///
/// OpenFeature's Rust SDK gives a provider no default value, and applications give theirs with `unwrap_or`. So a
/// feature without a value, which other SDKs resolve to the default with the reason `DISABLED`, is an error here: a
/// success would have to invent a value.
pub const DISABLED: &str = "DISABLED";

/// The [`EvaluationErrorCode::General`] message when FeatureHub rejected the connection. OpenFeature's Rust SDK has no
/// code of its own for `PROVIDER_FATAL`.
pub const PROVIDER_FATAL: &str = "PROVIDER_FATAL";

/// A feature's value for a context, before OpenFeature's rules.
#[derive(Debug)]
pub(crate) struct Evaluation {
    pub(crate) feature: Arc<FeatureState>,
    pub(crate) value: Value,
    pub(crate) strategy_id: Option<String>,
    pub(crate) split: bool,
}

/// `None` if there is no such feature, whatever the interceptors say.
pub(crate) fn evaluate(
    features: &Features,
    key: &str,
    context: &FeatureContext,
    interceptors: Option<&Interceptors>,
) -> Option<Evaluation> {
    let feature = features.get(key)?.clone();
    let (value, strategy_id, split) = if let Some(value) = interceptors.and_then(|i| i.intercept(&feature)) {
        (value, None, false)
    } else if feature.strategies.is_empty() {
        (feature.value.clone(), feature.strategy_id.clone(), false)
    } else if let Some(strategy) = find_match(&feature.strategies, &feature.id, context) {
        let split = strategy.percentage.unwrap_or(0) != 0;
        (strategy.value.clone(), Some(strategy.id.clone()), split)
    } else {
        (feature.value.clone(), None, false)
    };
    Some(Evaluation { feature, value, strategy_id, split })
}

pub(crate) fn failure(code: EvaluationErrorCode, message: impl Into<String>) -> EvaluationError {
    EvaluationError { code, message: Some(message.into()) }
}

/// A type OpenFeature asks for.
pub(crate) trait Kind: Sized {
    const FEATURE_TYPE: FeatureType;
    /// Interceptors may supply strings, so they are converted. The value is never null.
    fn convert(value: &Value) -> Result<Self, EvaluationErrorCode>;
}

impl Kind for bool {
    const FEATURE_TYPE: FeatureType = FeatureType::Boolean;
    fn convert(value: &Value) -> Result<Self, EvaluationErrorCode> {
        match value {
            Value::Bool(flag) => Ok(*flag),
            Value::String(text) if text == "true" => Ok(true),
            Value::String(text) if text == "false" => Ok(false),
            _ => Err(EvaluationErrorCode::TypeMismatch),
        }
    }
}

impl Kind for String {
    const FEATURE_TYPE: FeatureType = FeatureType::String;
    fn convert(value: &Value) -> Result<Self, EvaluationErrorCode> {
        match value {
            Value::Array(_) | Value::Object(_) => Err(EvaluationErrorCode::TypeMismatch),
            value => js::json_to_string(value).ok_or(EvaluationErrorCode::TypeMismatch),
        }
    }
}

impl Kind for f64 {
    const FEATURE_TYPE: FeatureType = FeatureType::Number;
    fn convert(value: &Value) -> Result<Self, EvaluationErrorCode> {
        let number = match value {
            Value::Number(number) => number.as_f64(),
            Value::String(text) => js::strict_number(text),
            _ => None,
        };
        number.ok_or(EvaluationErrorCode::TypeMismatch)
    }
}

impl Kind for i64 {
    const FEATURE_TYPE: FeatureType = FeatureType::Number;
    fn convert(value: &Value) -> Result<Self, EvaluationErrorCode> {
        let exact = match value {
            Value::Number(number) => number.as_i64(),
            Value::String(text) => text.parse().ok(),
            _ => None,
        };
        if let Some(number) = exact {
            return Ok(number);
        }
        // every whole double in this range is an i64
        let range = -(2f64.powi(63))..2f64.powi(63);
        let number = f64::convert(value)?;
        if number.fract() == 0.0 && range.contains(&number) {
            Ok(number as i64)
        } else {
            Err(EvaluationErrorCode::TypeMismatch)
        }
    }
}

impl Kind for StructValue {
    const FEATURE_TYPE: FeatureType = FeatureType::Json;
    fn convert(value: &Value) -> Result<Self, EvaluationErrorCode> {
        let parsed;
        let value = match value {
            Value::String(text) => {
                parsed = serde_json::from_str(text).map_err(|_| EvaluationErrorCode::ParseError)?;
                &parsed
            }
            value => value,
        };
        match to_open_feature(value) {
            Some(OpenFeatureValue::Struct(value)) => Ok(value),
            _ => Err(EvaluationErrorCode::TypeMismatch),
        }
    }
}

/// OpenFeature's Rust SDK has no null: one is left out.
fn to_open_feature(value: &Value) -> Option<OpenFeatureValue> {
    Some(match value {
        Value::Null => return None,
        Value::Bool(flag) => OpenFeatureValue::Bool(*flag),
        Value::Number(number) => match number.as_i64() {
            Some(number) => OpenFeatureValue::Int(number),
            None => OpenFeatureValue::Float(number.as_f64()?),
        },
        Value::String(text) => OpenFeatureValue::String(text.clone()),
        Value::Array(values) => OpenFeatureValue::Array(values.iter().filter_map(to_open_feature).collect()),
        Value::Object(fields) => {
            let fields =
                fields.iter().filter_map(|(name, value)| Some((name.clone(), to_open_feature(value)?)));
            OpenFeatureValue::Struct(StructValue { fields: fields.collect() })
        }
    })
}

/// Every resolved feature's metadata: its properties, then its version and type.
fn metadata(feature: &FeatureState) -> FlagMetadata {
    let mut metadata = FlagMetadata::default();
    for (name, value) in feature.properties.iter().flatten() {
        metadata.add_value(name, value.as_str());
    }
    if feature.version >= 0 {
        metadata.add_value("featureVersion", feature.version);
    }
    metadata.add_value("featureType", feature.feature_type.to_string());
    metadata
}

pub(crate) fn resolve<T: Kind>(
    key: &str,
    evaluation: Option<Evaluation>,
) -> Result<ResolutionDetails<T>, EvaluationError> {
    let Some(Evaluation { feature, value, strategy_id, split }) = evaluation else {
        return Err(failure(EvaluationErrorCode::FlagNotFound, format!("there is no feature \"{key}\"")));
    };
    // before the value: a feature of the wrong type is a mismatch even without one
    if feature.feature_type != T::FEATURE_TYPE {
        let message = format!("\"{key}\" is a {} feature, not {}", feature.feature_type, T::FEATURE_TYPE);
        return Err(failure(EvaluationErrorCode::TypeMismatch, message));
    }
    if value.is_null() {
        let message = match strategy_id {
            Some(id) => format!("the strategy \"{id}\" of \"{key}\" has no value"),
            None => format!("\"{key}\" has no value"),
        };
        return Err(failure(EvaluationErrorCode::General(DISABLED.into()), message));
    }
    let value = T::convert(&value).map_err(|code| {
        let message = match code {
            EvaluationErrorCode::ParseError => format!("the value of \"{key}\" is not valid JSON"),
            _ => format!("the value of \"{key}\" cannot be converted to the type asked for"),
        };
        failure(code, message)
    })?;
    let reason = match (&strategy_id, split) {
        (None, _) => EvaluationReason::Static,
        (Some(_), true) => EvaluationReason::Split,
        (Some(_), false) => EvaluationReason::TargetingMatch,
    };
    Ok(ResolutionDetails {
        value,
        variant: strategy_id,
        reason: Some(reason),
        flag_metadata: Some(metadata(&feature)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::tests::from_json;
    use open_feature::FlagMetadataValue;
    use serde_json::json;

    fn resolved<T: Kind>(
        feature: Value,
        context: Value,
    ) -> Result<ResolutionDetails<T>, EvaluationErrorCode> {
        let mut state = json!({"id": "fv", "key": "f", "version": 4});
        state.as_object_mut().unwrap().extend(feature.as_object().unwrap().clone());
        let state: FeatureState = serde_json::from_value(state).unwrap();
        let features = Arc::new([("f".to_owned(), Arc::new(state))].into());
        resolve("f", evaluate(&features, "f", &from_json(&context), None)).map_err(|error| error.code)
    }

    #[test]
    fn errors() {
        use EvaluationErrorCode::{General, ParseError, TypeMismatch};
        let none = || json!({});
        let disabled = General(DISABLED.into());
        assert_eq!(resolved::<String>(json!({"type": "STRING"}), none()).unwrap_err(), disabled);
        assert_eq!(
            resolved::<String>(json!({"type": "STRING", "v": "ormkorn"}), none()).unwrap_err(),
            disabled
        );
        assert_eq!(resolved::<bool>(json!({"type": "STRING"}), none()).unwrap_err(), TypeMismatch);
        assert_eq!(
            resolved::<bool>(json!({"type": "BOOLEAN", "value": "True"}), none()).unwrap_err(),
            TypeMismatch
        );
        assert_eq!(
            resolved::<f64>(json!({"type": "NUMBER", "value": "1e3"}), none()).unwrap_err(),
            TypeMismatch
        );
        for value in [json!(1.5), json!("tofu"), json!(1e300), json!(true)] {
            assert_eq!(
                resolved::<i64>(json!({"type": "NUMBER", "value": value}), none()).unwrap_err(),
                TypeMismatch
            );
        }
        let object = |text: &str| resolved::<StructValue>(json!({"type": "JSON", "value": text}), none());
        assert_eq!(object("{not json").unwrap_err(), ParseError);
        assert_eq!(object("[1]").unwrap_err(), TypeMismatch);
        assert_eq!(object("4").unwrap_err(), TypeMismatch);
        let missing = resolve::<bool>("always-wonder", None).unwrap_err();
        assert_eq!(missing.code, EvaluationErrorCode::FlagNotFound);
    }

    #[test]
    fn conversions() {
        fn value<T: Kind>(feature: Value) -> T {
            resolved(feature, json!({})).unwrap().value
        }
        assert!(value::<bool>(json!({"type": "BOOLEAN", "value": "true"})));
        for seven in [json!(7), json!(7.0), json!("7"), json!("7.0")] {
            assert_eq!(value::<i64>(json!({"type": "NUMBER", "value": seven})), 7);
        }
        assert_eq!(value::<i64>(json!({"type": "NUMBER", "value": i64::MAX})), i64::MAX);
        assert_eq!(value::<f64>(json!({"type": "NUMBER", "value": 3})), 3.0);
        assert_eq!(value::<String>(json!({"type": "STRING", "value": 1.0})), "1");
        let shop: StructValue =
            value(json!({"type": "JSON", "value": r#"{"shop":"omu&co","open":null,"sizes":[1,2.5]}"#}));
        assert_eq!(shop.fields.len(), 2);
        assert_eq!(shop.fields["shop"], OpenFeatureValue::String("omu&co".into()));
        assert_eq!(
            shop.fields["sizes"],
            OpenFeatureValue::Array(vec![OpenFeatureValue::Int(1), OpenFeatureValue::Float(2.5)])
        );
    }

    #[test]
    fn reasons_and_variants() {
        let check = |feature: Value, context: Value, value: &str, reason, variant: Option<&str>| {
            let details = resolved::<String>(feature, context).unwrap();
            assert_eq!(
                (details.value.as_str(), details.reason, details.variant.as_deref()),
                (value, Some(reason), variant)
            );
        };
        let plain = json!({"type": "STRING", "value": "durian"});
        check(plain, json!({}), "durian", EvaluationReason::Static, None);
        let applied = json!({"type": "STRING", "value": "durian", "v": "omu-co"});
        check(applied, json!({}), "durian", EvaluationReason::TargetingMatch, Some("omu-co"));

        let strategies = json!({"type": "STRING", "value": "plain", "strategies": [
            {"id": "chago", "value": "mango", "attributes": [
                {"conditional": "NOT_EQUALS", "fieldName": "country", "values": ["thailand"], "type": "STRING"}]},
            {"id": "omu-co", "value": "durian", "percentage": 1_000_000, "attributes": []},
        ]});
        let ling = json!({"userkey": "lingling", "country": "thailand"});
        check(strategies.clone(), ling, "durian", EvaluationReason::Split, Some("omu-co"));
        let orm = json!({"userkey": "orm", "country": "new_zealand"});
        check(strategies.clone(), orm, "mango", EvaluationReason::TargetingMatch, Some("chago"));
        check(strategies, json!({}), "plain", EvaluationReason::Static, None);
    }

    #[test]
    fn flag_metadata() {
        let of = |properties: Value| {
            let feature = json!({"type": "STRING", "value": "x", "fp": properties});
            resolved::<String>(feature, json!({})).unwrap().flag_metadata.unwrap().values
        };
        let (version, string) = (FlagMetadataValue::Int(4), |s: &str| FlagMetadataValue::String(s.into()));
        assert_eq!(
            of(json!(null)),
            [("featureVersion".into(), version.clone()), ("featureType".into(), string("STRING"))].into()
        );
        let metadata = of(json!({"featureVersion": "99", "shop": "omu&co"}));
        assert_eq!(metadata.len(), 3);
        assert_eq!((&metadata["featureVersion"], &metadata["shop"]), (&version, &string("omu&co")));
    }
}
