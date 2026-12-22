//! Tracking: events that are not flag evaluations (openfeature-resolution.yaml `tracking`).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use open_feature::{EvaluationContext, StructValue, Value as OpenFeatureValue};
use serde_json::{Map, Value};

use crate::context::{Attribute, FeatureContext, Scalar};

/// Something that happened in the application: a purchase, say.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct UsageEvent {
    /// The event's name, as given to [`track`](crate::FeatureHubProvider::track).
    pub name: String,
    /// The context's targeting key, or else its session.
    pub user_key: Option<String>,
    /// The context's other attributes, by FeatureHub's names.
    pub context_attributes: Map<String, Value>,
    /// The event's details, as given.
    pub additional_params: Map<String, Value>,
}

/// Receives the events an application tracks, to send to an analytics tool, say.
pub trait UsagePlugin: Send + Sync + 'static {
    /// Records an event. It is called on the caller's task, so should not block. An error is logged.
    fn record(&self, event: &UsageEvent) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

fn scalar_to_json(scalar: &Scalar) -> Value {
    match scalar {
        Scalar::Bool(flag) => (*flag).into(),
        Scalar::Int(number) => (*number).into(),
        Scalar::Float(number) => (*number).into(),
        text => text.to_js_string().into(),
    }
}

fn to_json(value: &OpenFeatureValue) -> Value {
    match value {
        OpenFeatureValue::Bool(flag) => (*flag).into(),
        OpenFeatureValue::Int(number) => (*number).into(),
        OpenFeatureValue::Float(number) => (*number).into(),
        OpenFeatureValue::String(text) => text.as_str().into(),
        OpenFeatureValue::Array(values) => values.iter().map(to_json).collect(),
        OpenFeatureValue::Struct(value) => Value::Object(fields_to_json(value)),
    }
}

fn fields_to_json(value: &StructValue) -> Map<String, Value> {
    value.fields.iter().map(|(name, value)| (name.clone(), to_json(value))).collect()
}

/// Gives an event to every plugin. Nothing that goes wrong reaches the caller.
pub(crate) fn track(
    plugins: &[Arc<dyn UsagePlugin>],
    name: &str,
    context: &EvaluationContext,
    details: &StructValue,
) {
    if plugins.is_empty() {
        return;
    }
    let context = match FeatureContext::from_open_feature(context) {
        Ok(context) => context,
        Err(error) => {
            log::warn!("the event \"{name}\" was not recorded: {error}");
            return;
        }
    };
    let user_key = context.get("userkey").or_else(|| context.get("session"));
    let attributes = context.iter().filter(|(name, _)| *name != "userkey").map(|(name, attribute)| {
        let value = match attribute {
            Attribute::One(scalar) => scalar_to_json(scalar),
            Attribute::List(scalars) => scalars.iter().map(scalar_to_json).collect(),
        };
        (name.clone(), value)
    });
    let event = UsageEvent {
        name: name.to_owned(),
        user_key: user_key.map(Attribute::joined),
        context_attributes: attributes.collect(),
        additional_params: fields_to_json(details),
    };
    for plugin in plugins {
        match catch_unwind(AssertUnwindSafe(|| plugin.record(&event))) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => log::warn!("a usage plugin failed to record \"{name}\": {error}"),
            Err(_) => log::error!("a usage plugin panicked recording \"{name}\""),
        }
    }
}
