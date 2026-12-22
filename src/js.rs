//! Conversions that must give JavaScript's answers, so every FeatureHub SDK agrees (rollout-strategies.yaml
//! `js_conversions`).

use std::cmp::Ordering;

use serde_json::Value;

/// JavaScript's `String(n)` for a double.
pub(crate) fn number_to_string(n: f64) -> String {
    if n.is_nan() {
        return "NaN".into();
    }
    if n.is_infinite() {
        return if n > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if n == 0.0 {
        return "0".into(); // -0 too
    }
    // `{:e}` is the shortest representation that reads back as n: d.ddde<exponent>
    let text = format!("{n:e}");
    let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if (-6..21).contains(&exponent) {
        format!("{n}")
    } else {
        let sign = if exponent > 0 { "+" } else { "" };
        format!("{mantissa}e{sign}{exponent}")
    }
}

/// A JSON number as JavaScript prints it.
pub(crate) fn json_number_to_string(n: &serde_json::Number) -> String {
    match (n.as_i64(), n.as_u64()) {
        (Some(n), _) => n.to_string(),
        (_, Some(n)) => n.to_string(),
        _ => number_to_string(n.as_f64().unwrap_or(f64::NAN)),
    }
}

/// A JSON value as a string; `None` for null.
pub(crate) fn json_to_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(json_number_to_string(n)),
        other => Some(other.to_string()),
    }
}

/// `strict_number`: a string that is exactly a decimal number (`^[+-]?[0-9]+(\.[0-9]+)?$`), as a double.
pub(crate) fn strict_number(text: &str) -> Option<f64> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let valid = match digits.split_once('.') {
        Some((whole, fraction)) => all_digits(whole) && all_digits(fraction),
        None => all_digits(digits),
    };
    if !valid {
        return None;
    }
    text.parse().ok().filter(|n: &f64| n.is_finite())
}

/// JavaScript's string ordering: by UTF-16 code unit.
pub(crate) fn compare_strings(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// JavaScript's `encodeURIComponent`.
pub(crate) fn encode_uri_component(text: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Decodes a query component: `%XX`, and `+` as a space.
pub(crate) fn decode_query_component(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |at: usize| bytes.get(at).and_then(|b| (*b as char).to_digit(16));
        match (bytes[i], hex(i + 1), hex(i + 2)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
                continue;
            }
            (b'+', ..) => out.push(b' '),
            (byte, ..) => out.push(byte),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// SHA-256 as 64 lowercase hex characters.
pub(crate) fn sha256_hex(text: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(text.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_print_as_javascript_prints_them() {
        for (n, text) in [
            (3.0, "3"),
            (0.5, "0.5"),
            (-0.0, "0"),
            (507598.258978, "507598.258978"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (1.5e-7, "1.5e-7"),
            (0.000001, "0.000001"),
            (f64::NAN, "NaN"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(number_to_string(n), text);
        }
    }

    #[test]
    fn strict_numbers() {
        for valid in ["0", "12", "-5", "+7", "007", "2.5", "-0.5", "100.0"] {
            assert!(strict_number(valid).is_some(), "{valid}");
        }
        for invalid in [
            "12abc", "1e3", "0x10", ".5", "-.5", "5.", " 3", "3 ", "1,000", "Infinity", "NaN", "", "+", "+-1",
        ] {
            assert!(strict_number(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn query_components_decode() {
        assert_eq!(decode_query_component("omu%26co+kwong%20pastry%"), "omu&co kwong pastry%");
    }
}
