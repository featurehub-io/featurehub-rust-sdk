//! Value interceptors: local overrides of features' values.

use std::sync::Arc;

use serde_json::Value;

use crate::model::FeatureState;

/// Overrides the values of features.
///
/// It only changes the value of a feature that exists: a flag FeatureHub (or a store) does not have is not found,
/// whatever an interceptor says.
pub trait ValueInterceptor: Send + Sync + 'static {
    /// The value to use for a feature, or `None` to leave it as it is. `Some(Value::Null)` is no value, so the
    /// application's default is used. A string is converted to the type asked for.
    fn intercept(&self, feature: &FeatureState) -> Option<Value>;
}

impl<F: Fn(&FeatureState) -> Option<Value> + Send + Sync + 'static> ValueInterceptor for F {
    fn intercept(&self, feature: &FeatureState) -> Option<Value> {
        self(feature)
    }
}

/// The interceptors, in order.
#[derive(Default)]
pub(crate) struct Interceptors(Vec<(Arc<dyn ValueInterceptor>, bool)>);

impl Interceptors {
    pub(crate) fn add(&mut self, interceptor: impl ValueInterceptor, overrides_locks: bool) {
        self.0.push((Arc::new(interceptor), overrides_locks));
    }

    pub(crate) fn intercept(&self, feature: &FeatureState) -> Option<Value> {
        self.0
            .iter()
            .filter(|(_, overrides_locks)| *overrides_locks || !feature.locked)
            .find_map(|(interceptor, _)| interceptor.intercept(feature))
    }
}
