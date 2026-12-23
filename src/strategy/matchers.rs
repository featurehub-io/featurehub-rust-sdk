//! The matchers, by field type (rollout-strategies.yaml `matchers`).
//!
//! Each takes one supplied element. [`matches`] gives `None` for an element that does not convert to the attribute's
//! type, which the caller drops.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use regress::Regex;
use serde_json::Value;

use super::date;
use super::netmask::Block;
use super::semver::{Range, Version};
use crate::context::Scalar;
use crate::js;
use crate::model::StrategyAttribute;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Conditional {
    Equals,
    NotEquals,
    StartsWith,
    EndsWith,
    Greater,
    GreaterEquals,
    Less,
    LessEquals,
    Includes,
    Excludes,
    Regex,
}

impl Conditional {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "EQUALS" => Self::Equals,
            "NOT_EQUALS" => Self::NotEquals,
            "STARTS_WITH" => Self::StartsWith,
            "ENDS_WITH" => Self::EndsWith,
            "GREATER" => Self::Greater,
            "GREATER_EQUALS" => Self::GreaterEquals,
            "LESS" => Self::Less,
            "LESS_EQUALS" => Self::LessEquals,
            "INCLUDES" => Self::Includes,
            "EXCLUDES" => Self::Excludes,
            "REGEX" => Self::Regex,
            _ => return None,
        })
    }

    /// Whether every supplied element has to match, rather than any.
    pub(crate) fn needs_every_element(self) -> bool {
        matches!(self, Self::NotEquals | Self::Excludes)
    }

    /// Whether an ordering satisfies EQUALS or one of the orderings; `None` for any other conditional.
    fn accepts(self, order: Option<Ordering>) -> Option<bool> {
        let test: fn(Ordering) -> bool = match self {
            Self::Equals => Ordering::is_eq,
            Self::Greater => Ordering::is_gt,
            Self::GreaterEquals => Ordering::is_ge,
            Self::Less => Ordering::is_lt,
            Self::LessEquals => Ordering::is_le,
            _ => return None,
        };
        Some(order.is_some_and(test))
    }
}

/// Whether one supplied element matches the attribute, or `None` if it is not of the attribute's type.
pub(crate) fn matches(
    attribute: &StrategyAttribute,
    conditional: Conditional,
    supplied: &Scalar,
) -> Option<bool> {
    let values = &attribute.values;
    match attribute.field_type.as_str() {
        "STRING" => Some(match_string(conditional, &strings(values), &supplied.to_js_string())),
        "NUMBER" => supplied.as_number().map(|n| match_number(conditional, values, n)),
        "SEMANTIC_VERSION" => Version::parse(&supplied.to_js_string())
            .map(|version| match_version(conditional, values, &version)),
        "DATE" => supplied
            .as_date_time()
            .map(|at| match_string(conditional, &strings(values), &date::format_date(at))),
        "DATETIME" => supplied.as_date_time().map(|at| {
            let values: Vec<String> = strings(values)
                .into_iter()
                .map(|value| date::parse(&value).map_or(value, date::format_date_time))
                .collect();
            match_string(conditional, &values, &date::format_date_time(at))
        }),
        "BOOLEAN" => supplied.as_bool().map(|b| match_boolean(conditional, values, b)),
        "IP_ADDRESS" => Block::parse_range(&supplied.to_js_string())
            .map(|range| match_address(conditional, values, range)),
        _ => None, // a type this SDK does not know never matches
    }
}

fn strings(values: &[Value]) -> Vec<String> {
    values.iter().filter_map(js::json_to_string).collect()
}

fn match_string(conditional: Conditional, values: &[String], supplied: &str) -> bool {
    let any = |test: &dyn Fn(&str) -> bool| values.iter().any(|value| test(value));
    match conditional {
        Conditional::NotEquals => !any(&|value| value == supplied),
        Conditional::StartsWith => any(&|value| supplied.starts_with(value)),
        Conditional::EndsWith => any(&|value| supplied.ends_with(value)),
        Conditional::Includes => any(&|value| supplied.contains(value)),
        Conditional::Excludes => !any(&|value| supplied.contains(value)),
        Conditional::Regex => {
            let supplied: Vec<u16> = supplied.encode_utf16().collect();
            any(&|value| {
                regex(value).is_some_and(|pattern| pattern.find_from_ucs2(&supplied, 0).next().is_some())
            })
        }
        _ => any(&|value| conditional.accepts(Some(js::compare_strings(supplied, value))) == Some(true)),
    }
}

fn match_number(conditional: Conditional, values: &[Value], supplied: f64) -> bool {
    let mut values = values.iter().filter_map(|value| match value {
        Value::Number(n) => n.as_f64(),
        Value::String(text) => js::strict_number(text),
        _ => None,
    });
    match conditional {
        Conditional::NotEquals => !values.any(|value| value == supplied),
        _ => values.any(|value| conditional.accepts(supplied.partial_cmp(&value)) == Some(true)),
    }
}

fn match_version(conditional: Conditional, values: &[Value], supplied: &Version) -> bool {
    let values = strings(values);
    let any_version = |conditional: Conditional| {
        values
            .iter()
            .filter_map(|value| Version::parse(value))
            .any(|value| conditional.accepts(Some(supplied.cmp(&value))) == Some(true))
    };
    let in_any_range =
        || values.iter().filter_map(|value| range(value)).any(|range| range.contains(supplied));
    match conditional {
        Conditional::NotEquals => !any_version(Conditional::Equals),
        Conditional::Includes => in_any_range(),
        Conditional::Excludes => !in_any_range(),
        _ => any_version(conditional),
    }
}

fn match_boolean(conditional: Conditional, values: &[Value], supplied: bool) -> bool {
    let first = values.iter().find_map(|value| match value {
        Value::Bool(b) => Some(*b),
        Value::String(text) => parse_bool(text),
        _ => None,
    });
    match (conditional, first) {
        (Conditional::Equals, Some(value)) => supplied == value,
        (Conditional::NotEquals, Some(value)) => supplied != value,
        _ => false,
    }
}

fn match_address(conditional: Conditional, values: &[Value], (first, last): (u32, u32)) -> bool {
    let blocks: Vec<Option<Block>> = strings(values).iter().map(|value| Block::parse(value)).collect();
    let within = |block: &Block| block.contains(first) && block.contains(last);
    match conditional {
        Conditional::Equals | Conditional::Includes => blocks.iter().flatten().any(within),
        // nothing can be said to be outside a block that cannot be read
        Conditional::NotEquals | Conditional::Excludes => {
            blocks.iter().all(|block| block.as_ref().is_some_and(|block| !within(block)))
        }
        _ => false,
    }
}

/// `true` or `false` in any case, and nothing else.
pub(crate) fn parse_bool(text: &str) -> Option<bool> {
    if text.eq_ignore_ascii_case("true") {
        Some(true)
    } else if text.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

/// Compiled patterns and ranges by their text (`None`: invalid). Strategies hold few, so a full cache is dropped
/// rather than evicted from.
type Cache<T> = LazyLock<Mutex<HashMap<String, Option<Arc<T>>>>>;
const CACHE_SIZE: usize = 1000;

static PATTERNS: Cache<Regex> = LazyLock::new(Mutex::default);
static RANGES: Cache<Range> = LazyLock::new(Mutex::default);

fn cached<T>(cache: &Cache<T>, text: &str, parse: fn(&str) -> Option<T>) -> Option<Arc<T>> {
    let mut cache = cache.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = cache.get(text) {
        return found.clone();
    }
    if cache.len() >= CACHE_SIZE {
        cache.clear();
    }
    let parsed = parse(text).map(Arc::new);
    cache.insert(text.to_owned(), parsed.clone());
    parsed
}

/// A JavaScript pattern without flags, which sees UTF-16 units: a character outside the basic plane is two of them,
/// in the pattern as in the text.
fn regex(text: &str) -> Option<Arc<Regex>> {
    cached(&PATTERNS, text, |text| {
        let mut rest: Vec<u16> = text.encode_utf16().collect();
        rest.reverse();
        let mut pattern = Vec::with_capacity(rest.len());
        while let Some(unit) = rest.pop() {
            if unit != u16::from(b'\\') {
                pattern.push(u32::from(unit));
            } else if let Some(surrogate) = escaped_surrogate(&rest) {
                // the engine would join two of these into one character: written out, it does not
                pattern.push(surrogate);
                rest.truncate(rest.len() - 5);
            } else if rest.ends_with(&[u16::from(b'{'), u16::from(b'u')]) {
                // the engine takes a code point here, but without flags this is the letter u, and a repeat
                pattern.extend(rest.pop().map(u32::from));
            } else {
                pattern.push(u32::from(unit));
                pattern.extend(rest.pop().map(u32::from));
            }
        }
        Regex::from_unicode(pattern.into_iter(), "").ok()
    })
}

/// The surrogate that `uXXXX` at the end of the reversed text stands for.
fn escaped_surrogate(reversed: &[u16]) -> Option<u32> {
    let escape: Vec<u16> = reversed.iter().rev().take(5).copied().collect();
    let digits = String::from_utf16(&escape).ok()?;
    let digits = digits.strip_prefix('u').filter(|digits| digits.len() == 4 && !digits.starts_with('+'))?;
    u32::from_str_radix(digits, 16).ok().filter(|unit| (0xd800..0xe000).contains(unit))
}

fn range(text: &str) -> Option<Arc<Range>> {
    cached(&RANGES, text, Range::parse)
}
