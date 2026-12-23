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

/// A name or value of an SDK's own in a query: as [`encode_uri_component`], and `'` as `%27`, which is how URL libraries
/// that follow the WHATWG standard always send it (featurehub-protocol.yaml `request_url.query_encode`).
pub(crate) fn encode_query(text: &str) -> String {
    encode_uri_component(text).replace('\'', "%27")
}

/// A query that was given, as it is sent: without tabs and line breaks, and with every character encoded that a query
/// cannot have, a `%` that starts no escape included (`request_url.invalid_characters`).
pub(crate) fn sendable_query(query: &str) -> String {
    use std::fmt::Write;
    let bytes: Vec<u8> = query.bytes().filter(|byte| !b"\t\n\r".contains(byte)).collect();
    let is_hex = |at: usize| bytes.get(at).is_some_and(u8::is_ascii_hexdigit);
    let mut out = String::with_capacity(bytes.len());
    for (i, &byte) in bytes.iter().enumerate() {
        let as_given = byte.is_ascii_alphanumeric()
            || b"-._~!$()*+,;=:@/?&".contains(&byte)
            || (byte == b'%' && is_hex(i + 1) && is_hex(i + 2));
        if as_given {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Decodes a query component: `%XX`, and `+` as a space. What is not valid is kept as well as it can be.
pub(crate) fn decode_query_component(text: &str) -> String {
    String::from_utf8_lossy(&decode_bytes(text)).into_owned()
}

/// Decodes the name of a query's parameter, `name=value`; if it cannot be decoded, it is as it was written.
pub(crate) fn parameter_name(parameter: &str) -> String {
    let name = parameter.split('=').next().unwrap_or_default();
    String::from_utf8(decode_bytes(name)).unwrap_or_else(|_| name.to_owned())
}

fn decode_bytes(text: &str) -> Vec<u8> {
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
    out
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
    fn queries_encode_what_they_cannot_have() {
        assert_eq!(encode_query("O'Neil & co"), "O%27Neil%20%26%20co");
        let allowed = "azAZ09-._~!$()*+,;=:@/?&%7e%E0";
        assert_eq!(sendable_query(allowed), allowed);
        assert_eq!(sendable_query("a\tb\r\n% %z %4 %\t41 100%"), "ab%25%20%25z%20%254%20%41%20100%25");
        assert_eq!(sendable_query("'\"<>{}|^`[]\\#"), "%27%22%3C%3E%7B%7D%7C%5E%60%5B%5D%5C%23");
        assert_eq!(sendable_query("\0\u{1f}\u{7f}玲"), "%00%1F%7F%E7%8E%B2");
    }

    #[test]
    fn query_components_decode() {
        assert_eq!(decode_query_component("omu%26co+kwong%20pastry%"), "omu&co kwong pastry%");
        assert_eq!(parameter_name("k%77ong+pastry=%zz=1"), "kwong pastry");
        assert_eq!(parameter_name("%6Cing%e0"), "%6Cing%e0");
    }
}
