use hawser_agents_core::protocol::ErrorKind;
use hawser_agents_core::yaml;
use serde_json::json;

const MAX_ALIASES: usize = 1_000;
const MAX_IMPLICIT_KEY_CHARS: usize = 1024;

fn rejection(text: &str) -> String {
    let error = yaml::parse(text).expect_err("parsed");
    assert_eq!(error.kind, ErrorKind::InvalidInput, "{}", error.message);
    error.message
}

fn aliases_of(anchor: &str, count: usize) -> String {
    vec![format!("*{anchor}"); count].join(", ")
}

fn nested_lists(depth: usize, innermost: &str) -> String {
    format!("{}{innermost}{}", "[".repeat(depth), "]".repeat(depth))
}

#[test]
fn yaml_core_schema_scalars() {
    let text =
        "- no\n- 010\n- 1_000\n- 1e3\n- 2026-12-11\n- ~\n- true\n- '010'\n- 0o17\n- 0x1F\n- -5\n";

    let parsed = yaml::parse(text).unwrap();

    assert_eq!(
        parsed,
        json!([
            "no",
            10,
            "1_000",
            1000.0,
            "2026-12-11",
            null,
            true,
            "010",
            15,
            31,
            -5
        ])
    );
}

#[test]
fn yaml_tags_and_documents() {
    let text = "s: !!str 010\ni: !!int 010\nf: !!float 1\nb: !!bool true\nn: !!null ~\nq: !!seq [1]\nm: !!map {a: 1}\n";

    let parsed = yaml::parse(text).unwrap();

    assert_eq!(
        parsed,
        json!({"s": "010", "i": 10, "f": 1.0, "b": true, "n": null, "q": [1], "m": {"a": 1}})
    );
    let cases = [
        (
            "python tag",
            "a: !!python/object:os.system x\n",
            "a: unsupported tag",
        ),
        ("custom tag", "a: !secret x\n", "a: unsupported tag"),
        ("tag of another kind", "a: !!seq x\n", "a: unsupported tag"),
        (
            "value outside its tag",
            "a: !!int ten\n",
            "a: does not match its tag",
        ),
        (
            "two documents",
            "a: 1\n---\nb: 2\n",
            "document: must hold exactly one YAML document",
        ),
        (
            "no document",
            "",
            "document: must hold exactly one YAML document",
        ),
    ];
    for (case, text, expected) in cases {
        assert_eq!(rejection(text), expected, "{case}");
    }
}

#[test]
fn yaml_rejects_values_json_cannot_hold() {
    let cases = [
        ("infinite float", "a: .inf\n", "a: must be a finite number"),
        (
            "decimal above u64",
            "a: 18446744073709551616\n",
            "a: must fit in 64 bits",
        ),
        (
            "decimal below i64",
            "a: -9223372036854775809\n",
            "a: must fit in 64 bits",
        ),
        (
            "hex above u64",
            "a: 0x10000000000000000\n",
            "a: must fit in 64 bits",
        ),
        (
            "non-string key",
            "1: a\n",
            "document: mapping keys must be strings",
        ),
        ("duplicate key", "a: 1\nb: 2\na: 3\n", "a: duplicate key"),
    ];
    for (case, text, expected) in cases {
        assert_eq!(rejection(text), expected, "{case}");
    }
}

#[test]
fn decimal_integers_at_the_64_bit_limits_stay_integers() {
    let parsed = yaml::parse("high: 18446744073709551615\nlow: -9223372036854775808\n").unwrap();

    assert_eq!(parsed, json!({"high": u64::MAX, "low": i64::MIN}));
}

#[test]
fn flow_implicit_keys_span_lines_up_to_1024_characters() {
    let multi_line_key = yaml::parse("{a\n b: 1}").unwrap();
    let longest_key = "k".repeat(MAX_IMPLICIT_KEY_CHARS);
    let at_limit = yaml::parse(&format!("{{{longest_key}: 1}}")).unwrap();
    let past_limit = format!("{{{longest_key}k: 1}}");

    assert_eq!(multi_line_key, json!({"a b": 1}));
    assert_eq!(at_limit, json!({longest_key: 1}));
    assert_eq!(
        rejection(&past_limit),
        "document: while parsing a flow mapping, did not find expected ',' or '}' at byte 1026 line 1 column 1027"
    );
}

#[test]
fn alias_count_limit() {
    let at_limit = format!("a: &a x\nb: [{}]\n", aliases_of("a", MAX_ALIASES));
    let past_limit = format!("a: &a x\nb: [{}]\n", aliases_of("a", MAX_ALIASES + 1));

    let parsed = yaml::parse(&at_limit).unwrap();

    assert_eq!(parsed["b"].as_array().unwrap().len(), MAX_ALIASES);
    assert_eq!(rejection(&past_limit), "b[1000]: exceeds 1000 aliases");
}

#[test]
fn alias_counts_toward_nesting_limit() {
    let text = format!(
        "a: &a {}\nb: {}\n",
        nested_lists(60, "x"),
        nested_lists(4, "*a")
    );

    assert_eq!(rejection(&text), "b[0][0][0][0]: exceeds 64 nesting levels");
}
