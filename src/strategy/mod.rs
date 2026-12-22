//! Rollout strategy evaluation (rollout-strategies.yaml).

pub(crate) mod date;
pub(crate) mod matchers;
mod murmur3;
mod netmask;
mod semver;
#[cfg(test)]
mod tests;

use std::collections::HashMap;

use time::OffsetDateTime;

use crate::context::{FeatureContext, Scalar};
use crate::model::{RolloutStrategy, StrategyAttribute};
use matchers::Conditional;

/// Where a key falls in a feature's percentage rollout: 0 to 999,999.
fn percentage_of(key: &str, feature_value_id: &str) -> i64 {
    let hash = murmur3::murmur3_32(format!("{key}{feature_value_id}").as_bytes());
    (f64::from(hash) / 4_294_967_296.0 * 1_000_000.0).floor() as i64
}

/// The first strategy that matches the context, if any.
pub(crate) fn find_match<'s>(
    strategies: &'s [RolloutStrategy],
    feature_value_id: &str,
    context: &FeatureContext,
) -> Option<&'s RolloutStrategy> {
    let default_key = context.default_percentage_key().filter(|key| !key.is_empty());
    let mut current: Option<(String, i64)> = None; // the last percentage key, and its percentage
    let mut used: HashMap<String, i64> = HashMap::new(); // per percentage key, the share given out so far

    strategies.iter().find(|strategy| {
        let share = strategy.percentage.unwrap_or(0);
        let has_attributes = !strategy.attributes.is_empty();
        if share == 0 {
            return has_attributes && attributes_match(&strategy.attributes, context);
        }
        if default_key.is_none() && strategy.percentage_attributes.is_empty() {
            return false;
        }

        let key = if strategy.percentage_attributes.is_empty() {
            default_key.clone().unwrap_or_default()
        } else {
            let parts: Vec<String> =
                strategy.percentage_attributes.iter().map(|name| context.percentage_part(name)).collect();
            parts.join("$")
        };
        let percentage = match &current {
            Some((current_key, percentage)) if *current_key == key => *percentage,
            _ => percentage_of(&key, feature_value_id),
        };
        current = Some((key.clone(), percentage));

        if has_attributes {
            // compared on its own: it neither uses nor adds to the share given out
            return percentage <= share && attributes_match(&strategy.attributes, context);
        }
        let base = used.entry(key).or_insert(0);
        *base += share;
        percentage <= *base
    })
}

fn attributes_match(attributes: &[StrategyAttribute], context: &FeatureContext) -> bool {
    attributes.iter().all(|attribute| attribute_matches(attribute, context))
}

fn attribute_matches(attribute: &StrategyAttribute, context: &FeatureContext) -> bool {
    let Some(conditional) = Conditional::parse(&attribute.conditional) else {
        return false;
    };
    let name = attribute.field_name.as_str();
    let supplied = context
        .get(name)
        .filter(|supplied| !(supplied.elements().is_empty() && name.eq_ignore_ascii_case("now")));
    let now;
    let elements = match supplied {
        Some(supplied) => supplied.elements(),
        // a date the context does not have is today, or now
        None if matches!(attribute.field_type.as_str(), "DATE" | "DATETIME") => {
            now = [Scalar::DateTime(OffsetDateTime::now_utc())];
            &now
        }
        None => return false,
    };

    let mut results =
        elements.iter().filter_map(|element| matchers::matches(attribute, conditional, element)).peekable();
    if results.peek().is_none() {
        return false; // nothing supplied is of the attribute's type
    }
    if conditional.needs_every_element() {
        results.all(|matched| matched)
    } else {
        results.any(|matched| matched)
    }
}
