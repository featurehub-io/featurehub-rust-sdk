use serde_json::{json, Value};

use super::*;
use crate::context::tests::from_json;
use crate::model::StrategyAttribute;

fn fixture() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/typescript_golden.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn matches_one(field_type: &str, conditional: &str, values: &Value, supplied: &Value) -> bool {
    let attribute: StrategyAttribute = serde_json::from_value(
        json!({"fieldName": "f", "type": field_type, "conditional": conditional, "values": values}),
    )
    .unwrap();
    attribute_matches(&attribute, &from_json(&json!({"f": supplied})))
}

#[test]
fn golden_murmur_and_percentages() {
    let fixture = fixture();
    for case in fixture["murmur"].as_array().unwrap() {
        let key = case["key"].as_str().unwrap();
        assert_eq!(u64::from(murmur3::murmur3_32(key.as_bytes())), case["hash"], "{key}");
    }
    let cases = fixture["percentage"].as_array().unwrap();
    assert_eq!(cases.len(), 400);
    for case in cases {
        let (key, id) = (case["key"].as_str().unwrap(), case["id"].as_str().unwrap());
        assert_eq!(percentage_of(key, id), case["value"], "{key} {id}");
    }
}

#[test]
fn golden_matchers() {
    let fixture = fixture();
    let cases = fixture["matchers"].as_array().unwrap();
    assert_eq!(cases.len(), 9493);
    let failures: Vec<&Value> = cases
        .iter()
        .filter(|case| {
            let matched = matches_one(
                case["type"].as_str().unwrap(),
                case["conditional"].as_str().unwrap(),
                &case["values"],
                &case["supplied"],
            );
            // "throw" means it must not match
            matched != case["result"].as_bool().unwrap_or(false)
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} failed, such as {:#?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
}

#[test]
fn golden_strategies() {
    let fixture = fixture();
    let cases = fixture["apply"].as_array().unwrap();
    assert_eq!(cases.len(), 465);
    for case in cases {
        let strategies: Vec<RolloutStrategy> = serde_json::from_value(case["strategies"].clone()).unwrap();
        let context = from_json(&case["context"]);
        let found = find_match(&strategies, case["featureValueId"].as_str().unwrap(), &context);
        if case["name"] == "empty strategy first" {
            // a TypeScript bug the specification says not to reproduce: the strategy after the empty one matches
            let expected = context.default_percentage_key().map(|_| "all");
            assert_eq!(found.map(|s| s.id.as_str()), expected, "{case}");
            continue;
        }
        assert_eq!(found.is_some(), case["matched"], "{case}");
        assert_eq!(found.map_or(&Value::Null, |s| &s.value), &case["value"], "{case}");
        assert_eq!(found.map(|s| s.id.as_str()), case["strategyId"].as_str(), "{case}");
    }
}

/// The vectors in the specification itself (`matcher_vectors`, `regex_vectors` and so on), copied as JSON.
fn specification() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/specification_vectors.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn specification_vectors() {
    let specification = specification();
    let mut failures = Vec::new();
    for (section, count) in [("matchers", 39), ("utc", 6), ("lists", 18), ("unicode", 5)] {
        let cases = specification[section].as_array().unwrap();
        assert_eq!(cases.len(), count, "{section}");
        failures.extend(cases.iter().filter(|case| {
            let text = |name: &str| case[name].as_str().unwrap();
            matches_one(text("type"), text("conditional"), &case["values"], &case["supplied"])
                != case["result"]
        }));
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn regex_vectors() {
    let specification = specification();
    let cases = specification["regex"].as_array().unwrap();
    assert_eq!(cases.len(), 36);
    let failures: Vec<_> = cases
        .iter()
        .filter(|case| {
            matches_one("STRING", "REGEX", &json!([case["pattern"]]), &case["supplied"]) != case["result"]
        })
        .collect();
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn regexes_are_javascripts() {
    // each result is JavaScript's
    for (pattern, supplied, expected) in [
        ("^.$", "🍍", false),
        ("^..$", "🍍", true),
        ("^🍍$", "🍍", true),
        ("^🍍{2}$", "🍍🍍", false),
        ("^[🍍]$", "🍍", false),
        ("[🍍]", "🍍", true),
        (r"^\ud83c\udf4d$", "🍍", true),
        (r"^\\ud83c$", r"\ud83c", true),
        ("^หลิง+", "หลิงงง", true),
        ("^鄺玲{2}$", "鄺玲玲", true),
        ("(?<ling>玲)\\k<ling>", "鄺玲玲", true),
        (r"^(?<a>x)\k<a>$", "xx", true),
        (r"^\x$", "x", true),
        (r"^\x4$", "x4", true),
        (r"^\x41$", "A", true),
        (r"^\u$", "u", true),
        (r"^\u12$", "u12", true),
        (r"^\u{2}$", "uu", true),
        (r"^\u0041$", "A", true),
        (r"^[\u{2}]$", "2", true),
        (r"^\\u{2}$", r"\uu", true),
    ] {
        assert_eq!(
            matches_one("STRING", "REGEX", &json!([pattern]), &json!(supplied)),
            expected,
            "{pattern}"
        );
    }
}

#[test]
fn dates_must_be_real() {
    let vectors = specification();
    let vectors = |name: &str| vectors["dates"][name].as_array().unwrap().clone();
    assert!(vectors("invalid").iter().all(|text| date::parse(text.as_str().unwrap()).is_none()));
    assert!(vectors("valid").iter().all(|text| date::parse(text.as_str().unwrap()).is_some()));
    for invalid in [
        "2020-13-45",
        "2020-00-10",
        "2020-02-30",
        "2021-02-29",
        "2020-04-31",
        "2020-02-30T10:00:00Z",
        "2021-05-05T24:00:00Z",
        "2021-05-05T10:60:00Z",
        "2021-05-05T23:59:60Z",
        "2021-05-05T10:00:00+24:00",
        "2021-05-05T10:00:00+05:75",
        "2021-05-05T10:00:00+99:99",
        "2021-05-05T10:00:00.Z",
        "2021-05-05T",
        "9999-12-31T23:59:59-23:59",
        "ปี2020-01-01",
    ] {
        assert!(date::parse(invalid).is_none(), "{invalid}");
        for field_type in ["DATE", "DATETIME"] {
            assert!(!matches_one(field_type, "NOT_EQUALS", &json!(["1999-01-01"]), &json!(invalid)));
        }
    }
    for valid in [
        "2020-02-29",
        "2021-05-05T23:59:59Z",
        "2021-05-05T10:00:00+23:59",
        " 2021-05-05t10:00z ",
        "2021-05-05T10:00-0330",
    ] {
        assert!(date::parse(valid).is_some(), "{valid}");
    }
}

#[test]
fn unknown_types_and_conditionals_never_match() {
    for conditional in ["EQUALS", "NOT_EQUALS", "EXCLUDES"] {
        assert!(!matches_one("COLOUR", conditional, &json!(["tofu"]), &json!("char-siu")));
        assert!(!matches_one("", conditional, &json!([]), &json!("char-siu")));
    }
    assert!(!matches_one("STRING", "SOUNDS_LIKE", &json!(["orm"]), &json!("orm")));
}

#[test]
fn percentage_keys() {
    let key = |context: Value, names: &[&str]| {
        let context = from_json(&context);
        names.iter().map(|name| context.percentage_part(name)).collect::<Vec<_>>().join("$")
    };
    assert_eq!(key(json!({"country": "nz", "device": "mobile"}), &["country", "device"]), "nz$mobile");
    assert_eq!(key(json!({"country": "", "device": "mobile"}), &["country", "device"]), "<none>$mobile");
    assert_eq!(key(json!({"country": 0}), &["country"]), "<none>");
    assert_eq!(key(json!({"country": ["a", "b"]}), &["country"]), "a,b");
}

#[test]
fn an_invalid_address_block_contains_nothing_and_rules_nothing_out() {
    for (conditional, values, supplied, expected) in [
        ("EQUALS", ["2001:db8::/32", "10.0.0.0/8"], "10.1.1.1", true),
        ("INCLUDES", ["10.0.0.0/33", "10.0.0.0/8"], "10.1.1.1", true),
        ("EQUALS", ["2001:db8::/32", "10.0.0.0/8"], "8.8.8.8", false),
        ("NOT_EQUALS", ["2001:db8::/32", "10.0.0.0/8"], "8.8.8.8", false),
        ("EXCLUDES", ["10.0.0.0/33", "10.0.0.0/8"], "8.8.8.8", false),
        ("EXCLUDES", ["192.168.0.0/16", "10.0.0.0/8"], "8.8.8.8", true),
    ] {
        for values in [values, [values[1], values[0]]] {
            let matched = matches_one("IP_ADDRESS", conditional, &json!(values), &json!(supplied));
            assert_eq!(matched, expected, "{conditional} {values:?} {supplied}");
        }
    }
}

#[test]
fn an_invalid_pattern_does_not_stop_the_others_matching() {
    for (values, supplied, expected) in
        [(["a++", "^orm$"], "orm", true), (["(", "^orm$"], "orm", true), (["[z-a]", "^orm$"], "ling", false)]
    {
        for values in [values, [values[1], values[0]]] {
            let matched = matches_one("STRING", "REGEX", &json!(values), &json!(supplied));
            assert_eq!(matched, expected, "{values:?} {supplied}");
        }
    }
}
