use serde::{Serialize, Serializer};
use serde_json::{Number, Value};

pub(crate) const EMPTY_OBJECT: &str = "{}";
const MAX_EXACT_INTEGER_F64: f64 = 9_007_199_254_740_992.0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Canonical(Box<str>);

impl Canonical {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_object(&self) -> bool {
        self.0.starts_with('{')
    }

    pub(crate) fn to_value(&self) -> Value {
        serde_json::from_str(&self.0).expect("canonical JSON parses")
    }

    pub fn depth(&self) -> usize {
        let mut depth = 0;
        let mut deepest = 0;
        let mut in_string = false;
        let mut escaped = false;
        for byte in self.0.bytes() {
            if in_string {
                match byte {
                    _ if escaped => escaped = false,
                    b'\\' => escaped = true,
                    b'"' => in_string = false,
                    _ => {}
                }
                continue;
            }
            match byte {
                b'"' => in_string = true,
                b'{' | b'[' => {
                    depth += 1;
                    deepest = deepest.max(depth);
                }
                b'}' | b']' => depth -= 1,
                _ => {}
            }
        }
        deepest
    }
}

impl From<Canonical> for String {
    fn from(canonical: Canonical) -> Self {
        canonical.0.into_string()
    }
}

pub fn encode(value: &Value) -> Canonical {
    let text = serde_json::to_string(&Normalized(value))
        .expect("a JSON value with string keys always serializes");
    Canonical(text.into_boxed_str())
}

struct Normalized<'a>(&'a Value);

impl Serialize for Normalized<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Number(number) => match integral_float(number) {
                Some(integer) => serializer.serialize_i64(integer),
                None => number.serialize(serializer),
            },
            Value::Array(items) => serializer.collect_seq(items.iter().map(Normalized)),
            Value::Object(members) => serializer.collect_map(
                members
                    .iter()
                    .map(|(key, member)| (key, Normalized(member))),
            ),
            other => other.serialize(serializer),
        }
    }
}

pub(crate) fn is_integer(number: &Number) -> bool {
    number.is_i64() || number.is_u64() || integral_float(number).is_some()
}

fn integral_float(number: &Number) -> Option<i64> {
    let float = number.as_f64().filter(|_| number.is_f64())?;
    let is_exact_integer = float.fract() == 0.0 && float.abs() <= MAX_EXACT_INTEGER_F64;
    is_exact_integer.then_some(float as i64)
}

pub fn string(text: &str) -> Canonical {
    encode(&Value::from(text))
}

pub fn object(members: &[(&str, &str)]) -> Canonical {
    assert!(
        members.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "canonical object keys must be strictly ascending"
    );
    let mut text = String::from("{");
    for (index, (key, value)) in members.iter().enumerate() {
        if index > 0 {
            text.push(',');
        }
        text.push_str(string(key).as_str());
        text.push(':');
        text.push_str(value);
    }
    text.push('}');
    Canonical(text.into_boxed_str())
}

pub fn sparse_object(members: &[(&'static str, Option<&str>)]) -> Canonical {
    let present: Vec<(&'static str, &str)> = members
        .iter()
        .filter_map(|&(key, value)| value.map(|value| (key, value)))
        .collect();
    object(&present)
}

pub fn strings(texts: &[String]) -> Canonical {
    let items: Vec<Canonical> = texts.iter().map(|text| string(text)).collect();
    let items: Vec<&str> = items.iter().map(Canonical::as_str).collect();
    array(&items)
}

pub fn array(items: &[&str]) -> Canonical {
    let mut text = String::from("[");
    text.push_str(&items.join(","));
    text.push(']');
    Canonical(text.into_boxed_str())
}

pub fn array_of(items: &[Canonical]) -> Canonical {
    let texts: Vec<&str> = items.iter().map(Canonical::as_str).collect();
    array(&texts)
}
