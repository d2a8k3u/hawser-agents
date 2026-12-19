use hawser_agents_core::canonical::{self, Canonical};
use serde_json::{Value, json};

fn canonical_of(text: &str) -> String {
    let value: Value = serde_json::from_str(text).unwrap();
    canonical::encode(&value).as_str().to_owned()
}

#[test]
fn encode_sorts_keys_compact() {
    assert_eq!(
        canonical_of(r#"{ "b": 1, "a": { "d": [1, 2], "c": "x" } }"#),
        r#"{"a":{"c":"x","d":[1,2]},"b":1}"#
    );
}

#[test]
fn normalizes_integral_floats() {
    let cases = [
        ("1.0", "1"),
        ("-0.0", "0"),
        ("2.5", "2.5"),
        ("9007199254740992.0", "9007199254740992"),
        (r#"{"x":[1.0]}"#, r#"{"x":[1]}"#),
    ];

    for (input, expected) in cases {
        assert_eq!(canonical_of(input), expected, "input {input}");
    }
}

#[test]
fn keeps_floats_beyond_2_pow_53_and_exponents() {
    for input in ["9007199254740994.0", "-9007199254740994.0", "1e21"] {
        let parsed: f64 = input.parse().unwrap();

        assert_eq!(
            canonical_of(input),
            serde_json::to_string(&parsed).unwrap(),
            "input {input}"
        );
    }
}

#[test]
fn keeps_non_ascii_raw() {
    let encoded = canonical::encode(&json!("é"));

    assert_eq!(encoded.as_str().as_bytes(), "\"é\"".as_bytes());
}

#[test]
#[should_panic(expected = "strictly ascending")]
fn object_rejects_unsorted_keys() {
    canonical::object(&[("b", "1"), ("a", "2")]);
}

#[test]
fn object_array_string_compose() {
    let cases: [(Canonical, &str); 4] = [
        (
            canonical::object(&[("a", "1"), ("b", "\"x\"")]),
            r#"{"a":1,"b":"x"}"#,
        ),
        (canonical::array(&["1", "{}"]), "[1,{}]"),
        (canonical::array(&[]), "[]"),
        (
            canonical::string("a\"b\n"),
            &serde_json::to_string("a\"b\n").unwrap(),
        ),
    ];

    for (encoded, expected) in &cases {
        assert_eq!(encoded.as_str(), *expected);
    }
}
