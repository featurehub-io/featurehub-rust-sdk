//! The evaluation context as FeatureHub sees it (featurehub-protocol.yaml `encoding.evaluation_context`).

use std::collections::BTreeMap;

use open_feature::{EvaluationContext, EvaluationContextFieldValue as Field, Value as OpenFeatureValue};
use time::OffsetDateTime;

use crate::js;
use crate::strategy::{date, matchers::parse_bool};

/// The Edge API's `StrategyAttributeWellKnownNames`: recognised in any case.
const WELL_KNOWN: [&str; 6] = ["device", "country", "platform", "userkey", "session", "version"];

/// One value of an attribute.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Scalar {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    DateTime(OffsetDateTime),
}

impl Scalar {
    /// How it is sent, and compared as a string.
    pub(crate) fn to_js_string(&self) -> String {
        match self {
            Self::String(s) => s.clone(),
            Self::Int(n) => n.to_string(),
            Self::Float(n) => js::number_to_string(*n),
            Self::Bool(b) => b.to_string(),
            Self::DateTime(at) => date::format_date_time(*at),
        }
    }

    pub(crate) fn as_number(&self) -> Option<f64> {
        match self {
            Self::Int(n) => Some(*n as f64),
            Self::Float(n) => Some(*n).filter(|n| n.is_finite()),
            Self::String(s) => js::strict_number(s),
            _ => None,
        }
    }

    pub(crate) fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            Self::String(s) => parse_bool(s),
            _ => None,
        }
    }

    pub(crate) fn as_date_time(&self) -> Option<OffsetDateTime> {
        match self {
            Self::DateTime(at) => Some(*at),
            Self::String(s) => date::parse(s),
            _ => None,
        }
    }

    /// JavaScript's truthiness.
    fn is_truthy(&self) -> bool {
        match self {
            Self::String(s) => !s.is_empty(),
            Self::Int(n) => *n != 0,
            Self::Float(n) => *n != 0.0 && !n.is_nan(),
            Self::Bool(b) => *b,
            Self::DateTime(_) => true,
        }
    }
}

/// An attribute: one value, or a list.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Attribute {
    One(Scalar),
    List(Vec<Scalar>),
}

impl Attribute {
    pub(crate) fn elements(&self) -> &[Scalar] {
        match self {
            Self::One(value) => std::slice::from_ref(value),
            Self::List(values) => values,
        }
    }

    pub(crate) fn joined(&self) -> String {
        self.strings().join(",")
    }

    fn strings(&self) -> Vec<String> {
        self.elements().iter().map(Scalar::to_js_string).collect()
    }
}

/// An evaluation context FeatureHub cannot use: an attribute that is not a string, number, boolean or date-time, or a
/// list of those.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidContext {
    /// The attribute at fault.
    pub attribute: String,
}

impl std::fmt::Display for InvalidContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the context attribute \"{}\" is not a string, number, boolean or date-time, or a list of those",
            self.attribute
        )
    }
}

impl std::error::Error for InvalidContext {}

/// The context's attributes, by FeatureHub's names.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FeatureContext(BTreeMap<String, Attribute>);

impl FeatureContext {
    pub(crate) fn from_open_feature(context: &EvaluationContext) -> Result<Self, InvalidContext> {
        // In a fixed order, so that two spellings of a key (Country, country) always give the same result.
        let mut fields: Vec<_> = context.custom_fields.iter().collect();
        fields.sort_by_key(|(name, _)| *name);
        let mut mapped = Self::default();
        for (name, field) in fields {
            let attribute = attribute_of(field).ok_or_else(|| InvalidContext { attribute: name.clone() })?;
            mapped.insert(name, attribute);
        }
        if let Some(key) = &context.targeting_key {
            mapped.insert("userkey", Attribute::One(Scalar::String(key.clone())));
        }
        Ok(mapped)
    }

    pub(crate) fn insert(&mut self, name: &str, attribute: Attribute) {
        let lower = name.to_lowercase();
        if lower == "targetingkey" || lower == "userkey" {
            // the user key is always one string
            self.0.insert("userkey".into(), Attribute::One(Scalar::String(attribute.joined())));
        } else if WELL_KNOWN.contains(&lower.as_str()) {
            self.0.insert(lower, attribute);
        } else {
            self.0.insert(name.to_owned(), attribute);
        }
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Attribute> {
        self.0.get(name)
    }

    /// Who it is for; `None` for nobody in particular.
    pub(crate) fn user(&self) -> Option<String> {
        self.get("userkey").map(Attribute::joined).filter(|key| !key.is_empty())
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &Attribute)> {
        self.0.iter()
    }

    /// The session, or else the user key.
    pub(crate) fn default_percentage_key(&self) -> Option<String> {
        self.get("session").or_else(|| self.get("userkey")).map(Attribute::joined)
    }

    /// An attribute's part of a percentage key.
    pub(crate) fn percentage_part(&self, name: &str) -> String {
        match self.get(name) {
            Some(Attribute::One(value)) if !value.is_truthy() => "<none>".into(),
            Some(attribute) => attribute.joined(),
            None => "<none>".into(),
        }
    }

    /// The attributes as they are sent: name to strings, without those that have no values.
    pub(crate) fn wire(&self) -> BTreeMap<String, Vec<String>> {
        self.0
            .iter()
            .map(|(name, attribute)| (name.clone(), attribute.strings()))
            .filter(|(_, values)| !values.is_empty())
            .collect()
    }
}

/// The `x-featurehub` header for a context's attributes; empty for none.
pub(crate) fn header_of(wire: &BTreeMap<String, Vec<String>>) -> String {
    let mut parts: Vec<String> = wire
        .iter()
        .map(|(name, values)| {
            format!("{}={}", js::encode_uri_component(name), js::encode_uri_component(&values.join(",")))
        })
        .collect();
    parts.sort();
    parts.join(",")
}

/// The `contextSha` parameter for a header.
pub(crate) fn context_sha(header: &str) -> String {
    if header.is_empty() {
        "0".into()
    } else {
        js::sha256_hex(header)
    }
}

fn attribute_of(field: &Field) -> Option<Attribute> {
    let one = |scalar| Some(Attribute::One(scalar));
    match field {
        Field::Bool(b) => one(Scalar::Bool(*b)),
        Field::Int(n) => one(Scalar::Int(*n)),
        Field::Float(n) => one(Scalar::Float(*n)),
        Field::String(s) => one(Scalar::String(s.clone())),
        Field::DateTime(at) => one(Scalar::DateTime(*at)),
        Field::Struct(any) => {
            // OpenFeature's Rust SDK has no list type, so lists arrive as an opaque struct (see `list`)
            fn list<T: Into<Scalar> + Clone + 'static>(
                any: &(dyn std::any::Any + Send + Sync),
            ) -> Option<Attribute> {
                let values = any.downcast_ref::<Vec<T>>()?;
                Some(Attribute::List(values.iter().cloned().map(Into::into).collect()))
            }
            let any = any.as_ref();
            if let Some(fields) = any.downcast_ref::<Vec<Field>>() {
                let scalars = fields.iter().map(|field| match attribute_of(field)? {
                    Attribute::One(scalar) => Some(scalar),
                    Attribute::List(_) => None,
                });
                return scalars.collect::<Option<_>>().map(Attribute::List);
            }
            if let Some(value) = any.downcast_ref::<OpenFeatureValue>() {
                return attribute_of_value(value);
            }
            list::<String>(any)
                .or_else(|| list::<&'static str>(any))
                .or_else(|| list::<i64>(any))
                .or_else(|| list::<f64>(any))
                .or_else(|| list::<bool>(any))
                .or_else(|| list::<OffsetDateTime>(any))
        }
    }
}

fn attribute_of_value(value: &OpenFeatureValue) -> Option<Attribute> {
    let scalar = |value: &OpenFeatureValue| match value {
        OpenFeatureValue::Bool(b) => Some(Scalar::Bool(*b)),
        OpenFeatureValue::Int(n) => Some(Scalar::Int(*n)),
        OpenFeatureValue::Float(n) => Some(Scalar::Float(*n)),
        OpenFeatureValue::String(s) => Some(Scalar::String(s.clone())),
        OpenFeatureValue::Array(_) | OpenFeatureValue::Struct(_) => None,
    };
    match value {
        OpenFeatureValue::Array(values) => {
            values.iter().map(scalar).collect::<Option<_>>().map(Attribute::List)
        }
        value => scalar(value).map(Attribute::One),
    }
}

macro_rules! scalar_from {
    ($($from:ty => $variant:ident),+) => {
        $(impl From<$from> for Scalar {
            fn from(value: $from) -> Self {
                Self::$variant(value.into())
            }
        })+
    };
}
scalar_from!(String => String, &'static str => String, i64 => Int, f64 => Float, bool => Bool, OffsetDateTime => DateTime);

/// A list, for an evaluation context's custom field. OpenFeature's Rust SDK has no list type of its own.
///
/// ```
/// use featurehub_openfeature::list;
/// use open_feature::EvaluationContext;
///
/// let context = EvaluationContext::default()
///     .with_targeting_key("user-1")
///     .with_custom_field("roles", list(["admin", "viewer"]));
/// ```
pub fn list<T: Into<Field>>(values: impl IntoIterator<Item = T>) -> Field {
    Field::new_struct(values.into_iter().map(Into::into).collect::<Vec<Field>>())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// A context from JSON, as the specifications' vectors write them.
    pub(crate) fn from_json(attributes: &Value) -> FeatureContext {
        let scalar = |value: &Value| match value {
            Value::String(s) => Some(Scalar::String(s.clone())),
            Value::Bool(b) => Some(Scalar::Bool(*b)),
            Value::Number(n) => {
                Some(n.as_i64().map_or_else(|| Scalar::Float(n.as_f64().unwrap()), Scalar::Int))
            }
            _ => None,
        };
        let mut context = FeatureContext::default();
        for (name, value) in attributes.as_object().unwrap() {
            let attribute = match value {
                Value::Array(values) => Attribute::List(values.iter().filter_map(scalar).collect()),
                value => match scalar(value) {
                    Some(value) => Attribute::One(value),
                    None => continue,
                },
            };
            context.insert(name, attribute);
        }
        context
    }

    #[test]
    fn header_and_context_sha_vectors() {
        for (attributes, header, sha) in [
            (json!({}), "", "0"),
            (
                json!({"userkey": ["fred"], "country": ["nz"]}),
                "country=nz,userkey=fred",
                "bbaf44b81bc349603f38ece814e9b741fea50e58990db3bd24988ee69eec0603",
            ),
            (
                json!({"shop": ["a&b", "c d"]}),
                "shop=a%26b%2Cc%20d",
                "5f2930219932130037f572be9de4ae5cea89983dba663d9400437a63c1dea22c",
            ),
            (
                json!({"my key": ["x"], "a,b=c": ["y"]}),
                "a%2Cb%3Dc=y,my%20key=x",
                "a9d1b1707b4d38824da99d1daf06a1b9b24f7d1397d0e138153a946f1575d40a",
            ),
            (
                json!({"name": ["Mary Jane+O'Neil ~*()!"]}),
                "name=Mary%20Jane%2BO'Neil%20~*()!",
                "ff5b8c6d2cc3bbebfc3285b9106b3b300082ecfc5db6d1e4e37e685d0dbbe653",
            ),
            (
                json!({"city": ["Zürich"], "greeting": ["สวัสดี"]}),
                "city=Z%C3%BCrich,greeting=%E0%B8%AA%E0%B8%A7%E0%B8%B1%E0%B8%AA%E0%B8%94%E0%B8%B5",
                "d0f83f10b3e4f06cc9e3d57736c75f91dce1f16ed6035f0b430ccd7f37a50dce",
            ),
            (
                json!({"a!": ["1"], "a ": ["2"]}),
                "a!=1,a%20=2",
                "16cab394e891c04ba620debb77279050b6a88e4b58da3bffeb286c4428289e72",
            ),
            (
                json!({"userkey": ["fred"], "empty": [], "gone": [null]}),
                "userkey=fred",
                "6a1d1fa42d1c1917552a255a940792205cb62cc2efd6613ab5a3f75d0038518b",
            ),
            (
                json!({"version": [3.0], "beta": [true], "ratio": [0.5]}),
                "beta=true,ratio=0.5,version=3",
                "b8ec246368e079b0f2b84682231065d867c943e964b5d5acfb557c86cb45b0fb",
            ),
        ] {
            let actual = header_of(&from_json(&attributes).wire());
            assert_eq!(actual, header);
            assert_eq!(context_sha(&actual), sha, "{header}");
        }
    }

    #[test]
    fn maps_an_open_feature_context() {
        let at = date::parse("2026-11-17T02:47:28.456Z").unwrap() + time::Duration::milliseconds(456);
        let context = EvaluationContext::default()
            .with_targeting_key("หลิงหลิง")
            .with_custom_field("Country", "thailand")
            .with_custom_field("fhubWhenActive", "always wonder")
            .with_custom_field("seen", at)
            .with_custom_field("shops", list(["kwong pastry", "omu&co"]))
            .with_custom_field("sizes", Field::new_struct(vec![1i64, 2]));
        let wire = FeatureContext::from_open_feature(&context).unwrap().wire();
        assert_eq!(wire["userkey"], ["หลิงหลิง"]);
        assert_eq!(wire["country"], ["thailand"]);
        assert_eq!(wire["fhubWhenActive"], ["always wonder"]);
        assert_eq!(wire["seen"], ["2026-11-17T02:47:28Z"]);
        assert_eq!(wire["shops"], ["kwong pastry", "omu&co"]);
        assert_eq!(wire["sizes"], ["1", "2"]);
    }

    #[test]
    fn rejects_values_featurehub_cannot_represent() {
        #[derive(Debug)]
        struct Shop;
        for field in [
            Field::new_struct(Shop),
            list([list(["chago"])]),
            Field::new_struct(OpenFeatureValue::Struct(Default::default())),
        ] {
            let context = EvaluationContext::default().with_custom_field("shop", field);
            let error = FeatureContext::from_open_feature(&context).unwrap_err();
            assert_eq!(error.attribute, "shop");
        }
    }
}
