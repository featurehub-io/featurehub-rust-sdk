//! SemVer 2.0.0 versions and node-semver ranges (rollout-strategies.yaml `matchers.SEMANTIC_VERSION`).
//!
//! Ranges are a port of node-semver 7's `Range` with its default options: the same patterns and the same rewriting
//! steps, run by an ECMAScript regular expression engine, so a range means what it means to npm.

use std::cmp::Ordering;
use std::sync::LazyLock;

use regress::{Match, Regex};

const MAX_NUMBER: u64 = (1 << 53) - 1;
const MAX_LENGTH: usize = 256;

const BUILD: &str = r"(?:\+(?:[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*))";
/// Four groups: major, minor, patch and pre-release.
const X_RANGE: &str = r"[v= ]*(0|[1-9]\d*|x|X|\*)(?:\.(0|[1-9]\d*|x|X|\*)(?:\.(0|[1-9]\d*|x|X|\*)(?:-((?:\d*[a-zA-Z-][a-zA-Z0-9-]*|0|[1-9]\d*)(?:\.(?:\d*[a-zA-Z-][a-zA-Z0-9-]*|0|[1-9]\d*))*))?(?:\+(?:[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*))?)?)?";
const LOOSE: &str = r"[v= ]*\d+\.\d+\.\d+(?:-?(?:\d*[a-zA-Z-][a-zA-Z0-9-]*|\d+)(?:\.(?:\d*[a-zA-Z-][a-zA-Z0-9-]*|\d+))*)?(?:\+(?:[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*))?";

macro_rules! pattern {
    ($name:ident, $($text:tt)+) => {
        static $name: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(&format!($($text)+)).expect("a valid pattern"));
    };
}
pattern!(BUILD_PATTERN, "{BUILD}");
pattern!(HYPHEN, "^({X_RANGE}) - ({X_RANGE})$");
pattern!(COMPARATOR_TRIM, "( ?)((?:<|>)?=?) ?({LOOSE}|{X_RANGE})");
pattern!(TILDE_TRIM, "~>? ");
pattern!(TILDE, "^~>?{X_RANGE}$");
pattern!(CARET, r"^\^{X_RANGE}$");
pattern!(X_RANGE_PATTERN, "^((?:<|>)?=?){X_RANGE}$");
pattern!(STAR, r"[<>]?=?\*");

/// A version. Build metadata, which has no part in precedence, is dropped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Version {
    core: [u64; 3],
    prerelease: Vec<Identifier>,
}

/// A pre-release identifier. A numeric one is lower than any other.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Identifier {
    /// Its length then its digits: without leading zeros that is numeric order, for any size of number.
    Numeric(usize, String),
    Text(String),
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.core.cmp(&other.core).then_with(|| {
            match (self.prerelease.is_empty(), other.prerelease.is_empty()) {
                (false, false) => self.prerelease.cmp(&other.prerelease),
                // a pre-release is lower than its release
                (own, others) => own.cmp(&others),
            }
        })
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Version {
    /// A version with an optional leading `v`, whose missing minor or patch is 0.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        if text.len() > MAX_LENGTH {
            return None;
        }
        let text = text.strip_prefix('v').unwrap_or(text);
        let (text, build) = match text.split_once('+') {
            Some((text, build)) => (text, Some(build)),
            None => (text, None),
        };
        let (numbers, prerelease) = match text.split_once('-') {
            Some((numbers, prerelease)) => (numbers, Some(prerelease)),
            None => (text, None),
        };

        let parts: Vec<&str> = numbers.split('.').collect();
        if parts.len() > 3 || (parts.len() < 3 && (prerelease.is_some() || build.is_some())) {
            return None;
        }
        let mut core = [0; 3];
        for (number, part) in core.iter_mut().zip(&parts) {
            if !is_numeric(part) {
                return None;
            }
            *number = part.parse().ok().filter(|n| *n <= MAX_NUMBER)?;
        }
        if build.is_some_and(|build| !build.split('.').all(is_identifier)) {
            return None;
        }
        let prerelease = match prerelease {
            None => Vec::new(),
            Some(text) => text
                .split('.')
                .map(|part| {
                    if is_numeric(part) {
                        Some(Identifier::Numeric(part.len(), part.to_owned()))
                    } else if is_identifier(part) && !part.bytes().all(|b| b.is_ascii_digit()) {
                        Some(Identifier::Text(part.to_owned()))
                    } else {
                        None
                    }
                })
                .collect::<Option<_>>()?,
        };
        Some(Self { core, prerelease })
    }
}

/// Digits without a leading zero.
fn is_numeric(text: &str) -> bool {
    !text.is_empty()
        && text.bytes().all(|b| b.is_ascii_digit())
        && (text.len() == 1 || !text.starts_with('0'))
}

fn is_identifier(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Operator {
    Equal,
    Greater,
    GreaterEqual,
    Less,
    LessEqual,
}

#[derive(Clone, Debug)]
struct Comparator {
    operator: Operator,
    version: Version,
}

impl Comparator {
    fn parse(text: &str) -> Option<Self> {
        let (operator, version) = [
            (">=", Operator::GreaterEqual),
            ("<=", Operator::LessEqual),
            (">", Operator::Greater),
            ("<", Operator::Less),
            ("=", Operator::Equal),
            ("", Operator::Equal),
        ]
        .into_iter()
        .find_map(|(prefix, operator)| Some((operator, text.strip_prefix(prefix)?)))?;
        // unlike a version on its own, a comparator's needs all three parts
        if version.split(['-', '+']).next()?.split('.').count() != 3 {
            return None;
        }
        Some(Self { operator, version: Version::parse(version)? })
    }

    fn test(&self, version: &Version) -> bool {
        let order = version.cmp(&self.version);
        match self.operator {
            Operator::Equal => order.is_eq(),
            Operator::Greater => order.is_gt(),
            Operator::GreaterEqual => order.is_ge(),
            Operator::Less => order.is_lt(),
            Operator::LessEqual => order.is_le(),
        }
    }

    /// `<0.0.0-0`, which no version satisfies.
    fn is_null_set(&self) -> bool {
        self.operator == Operator::Less
            && self.version.core == [0; 3]
            && self.version.prerelease == [Identifier::Numeric(1, "0".into())]
    }
}

/// A range: its alternatives (`||`), each the comparators a version must all satisfy (none: any version).
#[derive(Clone, Debug)]
pub(crate) struct Range(Vec<Vec<Comparator>>);

impl Range {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let text = text.split(is_js_whitespace).filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" ");
        let mut alternatives =
            text.split("||").map(|part| parse_comparators(part.trim())).collect::<Option<Vec<_>>>()?;
        let null_set = |set: &Vec<Comparator>| set.first().is_some_and(Comparator::is_null_set);
        if alternatives.iter().all(null_set) {
            alternatives.truncate(1);
        } else {
            alternatives.retain(|set| !null_set(set));
            // "any version" becomes the whole range, dropping the pre-releases the others name
            if alternatives.iter().any(Vec::is_empty) {
                alternatives = vec![Vec::new()];
            }
        }
        Some(Self(alternatives))
    }

    /// Whether the version satisfies the range. A pre-release must also be named, as a pre-release of the same
    /// version, by a comparator of the alternative it satisfies.
    pub(crate) fn contains(&self, version: &Version) -> bool {
        self.0.iter().any(|set| {
            set.iter().all(|comparator| comparator.test(version))
                && (version.prerelease.is_empty()
                    || set.iter().any(|comparator| {
                        !comparator.version.prerelease.is_empty() && comparator.version.core == version.core
                    }))
        })
    }
}

fn is_js_whitespace(c: char) -> bool {
    (c.is_whitespace() && c != '\u{85}') || c == '\u{feff}'
}

/// node-semver's `Range.parseRange`: the comparators of one alternative.
fn parse_comparators(text: &str) -> Option<Vec<Comparator>> {
    let text = BUILD_PATTERN.replace_all(text, "");
    let text = rewrite(&HYPHEN, &text, hyphen);
    let text = COMPARATOR_TRIM.replace_all_with(&text, |m: &Match| {
        // "> 1.2.3" is ">1.2.3"
        (1..=3).map(|i| group(&text, m, i)).collect::<String>()
    });
    let text = TILDE_TRIM.replace_all(&text, "~").replace("^ ", "^");

    let text = rewrite_words(&text, |word| rewrite(&CARET, word, caret));
    let text = rewrite_words(&text, |word| rewrite(&TILDE, word, tilde));
    let text = rewrite_words(&text, |word| {
        let word = rewrite(&X_RANGE_PATTERN, word, x_range);
        // "any version" adds nothing to the other comparators
        let word = match STAR.find(&word) {
            Some(star) => format!("{}{}", &word[..star.start()], &word[star.end()..]),
            None => word,
        };
        if word == ">=0.0.0" {
            String::new()
        } else {
            word
        }
    });

    let comparators: Vec<Comparator> =
        text.split_whitespace().map(Comparator::parse).collect::<Option<_>>()?;
    match comparators.iter().find(|comparator| comparator.is_null_set()) {
        Some(null_set) => Some(vec![null_set.clone()]),
        None => Some(comparators),
    }
}

fn group<'t>(text: &'t str, m: &Match, index: usize) -> &'t str {
    m.group(index).map_or("", |range| &text[range])
}

/// The text, or if the (fully anchored) pattern matches it, what `replace` makes of its groups.
fn rewrite(pattern: &Regex, text: &str, replace: fn(&dyn Fn(usize) -> String) -> String) -> String {
    match pattern.find(text) {
        Some(m) => replace(&|index| match index {
            0 => text.to_owned(),
            index => group(text, &m, index).to_owned(),
        }),
        None => text.to_owned(),
    }
}

fn rewrite_words(text: &str, replace: impl Fn(&str) -> String) -> String {
    text.split_whitespace().map(replace).collect::<Vec<_>>().join(" ")
}

/// Whether a part is missing or a wildcard.
fn is_x(part: &str) -> bool {
    matches!(part, "" | "x" | "X" | "*")
}

/// A part plus one. One that is too large stays as it is, and is then rejected as a version.
fn next(part: &str) -> String {
    part.parse::<u64>().ok().and_then(|n| n.checked_add(1)).map_or(part.to_owned(), |n| n.to_string())
}

fn with_prerelease(version: String, prerelease: &str) -> String {
    if prerelease.is_empty() {
        version
    } else {
        format!("{version}-{prerelease}")
    }
}

/// `~1` is `1.x`, `~1.2` is `1.2.x`, `~1.2.3` is `>=1.2.3 <1.3.0-0`.
fn tilde(groups: &dyn Fn(usize) -> String) -> String {
    let [major, minor, patch, prerelease] = [1, 2, 3, 4].map(groups);
    if is_x(&major) {
        String::new()
    } else if is_x(&minor) {
        format!(">={major}.0.0 <{}.0.0-0", next(&major))
    } else {
        let from = if is_x(&patch) {
            format!("{major}.{minor}.0")
        } else {
            with_prerelease(format!("{major}.{minor}.{patch}"), &prerelease)
        };
        format!(">={from} <{major}.{}.0-0", next(&minor))
    }
}

/// `^1.2.3` is `>=1.2.3 <2.0.0-0`, `^0.2.3` is `>=0.2.3 <0.3.0-0`, `^0.0.3` is `>=0.0.3 <0.0.4-0`.
fn caret(groups: &dyn Fn(usize) -> String) -> String {
    let [major, minor, patch, prerelease] = [1, 2, 3, 4].map(groups);
    if is_x(&major) {
        return String::new();
    }
    let below_major = format!("{}.0.0-0", next(&major));
    if is_x(&minor) {
        return format!(">={major}.0.0 <{below_major}");
    }
    let below_minor = format!("{major}.{}.0-0", next(&minor));
    if is_x(&patch) {
        let below = if major == "0" { below_minor } else { below_major };
        return format!(">={major}.{minor}.0 <{below}");
    }
    let below = match (major.as_str(), minor.as_str()) {
        ("0", "0") => format!("{major}.{minor}.{}-0", next(&patch)),
        ("0", _) => below_minor,
        _ => below_major,
    };
    format!(">={} <{below}", with_prerelease(format!("{major}.{minor}.{patch}"), &prerelease))
}

/// `1.x` is `>=1.0.0 <2.0.0-0`, `>1.2` is `>=1.3.0`, `<=1.2` is `<1.3.0-0`, `*` is any version.
fn x_range(groups: &dyn Fn(usize) -> String) -> String {
    let [operator, major, minor, patch] = [1, 2, 3, 4].map(groups);
    // complete, or a number after a wildcard (1.x.3), which is then rejected as a version
    if !is_x(&patch) || (is_x(&major) && !is_x(&minor)) {
        return groups(0);
    }
    if is_x(&major) {
        return if operator == ">" || operator == "<" { "<0.0.0-0" } else { "*" }.into();
    }
    let (from, to) = if is_x(&minor) {
        (format!("{major}.0.0"), format!("{}.0.0", next(&major)))
    } else {
        (format!("{major}.{minor}.0"), format!("{major}.{}.0", next(&minor)))
    };
    match operator.as_str() {
        ">" => format!(">={to}"),
        ">=" => format!(">={from}"),
        "<" => format!("<{from}-0"),
        "<=" => format!("<{to}-0"),
        _ => format!(">={from} <{to}-0"),
    }
}

/// `1.2.3 - 2.3.4` is `>=1.2.3 <=2.3.4`, `1.2 - 2.3` is `>=1.2.0 <2.4.0-0`.
fn hyphen(groups: &dyn Fn(usize) -> String) -> String {
    let [from, major, minor, patch] = [1, 2, 3, 4].map(groups);
    let from = if is_x(&major) {
        String::new()
    } else if is_x(&minor) {
        format!(">={major}.0.0")
    } else if is_x(&patch) {
        format!(">={major}.{minor}.0")
    } else {
        format!(">={from}")
    };
    let [to, major, minor, patch, prerelease] = [6, 7, 8, 9, 10].map(groups);
    let to = if is_x(&major) {
        String::new()
    } else if is_x(&minor) {
        format!("<{}.0.0-0", next(&major))
    } else if is_x(&patch) {
        format!("<{major}.{}.0-0", next(&minor))
    } else if !prerelease.is_empty() {
        format!("<={major}.{minor}.{patch}-{prerelease}")
    } else {
        format!("<={to}")
    };
    format!("{from} {to}").trim().to_owned()
}
