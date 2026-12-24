use std::collections::BTreeMap;

use hawser_agents_core::mcp::{exposed_name, header_plan, header_value, headers};
use hawser_agents_core::protocol::Path;
use hawser_agents_core::{Run, call_json};
use serde_json::{Value, json};

const SERVER: &str = "docs";
const SERVER_WILDCARD: &str = "docs/*";
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const EXPOSED_NAME_MAX_LEN: usize = 64;
const TOOL_NAME_MAX_CHARS: usize = 128;
const DESCRIPTION_MAX_BYTES: usize = 16 * 1024;
const PAYLOAD_DEPTH_MAX: usize = 64;
const MAX_TOOLS: usize = 1024;
const INPUT_SCHEMA_MAX_BYTES: usize = 64 * 1024;
const PADDED_SCHEMA_OVERHEAD: &str = r#"{"type":"object","x-pad":""}"#;
const REQUIRES_V1: &str = r#"requires "v":1"#;

fn query_schema() -> Value {
    json!({"type": "object", "properties": {"q": {"type": "string"}}})
}

fn header_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "region": {"type": "string", "x-mcp-header": "Region"},
            "limit": {"type": "integer", "x-mcp-header": "Limit"},
            "dry": {"type": "boolean", "x-mcp-header": "Dry"},
            "note": {"type": ["string", "null"], "x-mcp-header": "Note"},
            "filter": {
                "type": "object",
                "properties": {"owner": {"type": "string", "x-mcp-header": "Owner"}},
            },
        },
    })
}

fn schema_of_depth(depth: usize) -> Value {
    let mut nested = json!(0);
    for _ in 1..depth {
        nested = json!([nested]);
    }
    json!({"type": "object", "x-nested": nested})
}

fn schema_of_bytes(bytes: usize) -> Value {
    let padding = "p".repeat(bytes - PADDED_SCHEMA_OVERHEAD.len());
    json!({"type": "object", "x-pad": padding})
}

fn invalid_annotation_schemas() -> Vec<Value> {
    vec![
        json!({"type": "object", "properties": {"p": {"type": "number", "x-mcp-header": "P"}}}),
        json!({"type": "object", "properties": {"p": {
            "type": "array",
            "items": {"type": "string", "x-mcp-header": "P"},
        }}}),
        json!({"type": "object", "properties": {"p": {
            "oneOf": [{"type": "string", "x-mcp-header": "P"}],
        }}}),
        json!({
            "type": "object",
            "properties": {"p": {"$ref": "#/$defs/s"}},
            "$defs": {"s": {"type": "string", "x-mcp-header": "P"}},
        }),
        json!({"type": "object", "properties": {
            "a": {"type": "string", "x-mcp-header": "Region"},
            "b": {"type": "string", "x-mcp-header": "region"},
        }}),
        json!({"type": "object", "properties": {"p": {"type": "string", "x-mcp-header": "Re gion"}}}),
        json!({"type": "object", "properties": {"p": {"type": "string", "x-mcp-header": ""}}}),
        json!({"type": "object", "properties": {"p": {"type": "string", "x-mcp-header": 5}}}),
    ]
}

fn listing(tools: &[Value]) -> Value {
    let request = json!({"type": "mcp_tools", "server": SERVER, "tools": tools});
    let doc = call_json(&serde_json::to_vec(&request).unwrap());
    let parsed: Value = serde_json::from_str(&doc).unwrap();
    parsed
        .get("ok")
        .unwrap_or_else(|| panic!("listing rejected: {doc}"))
        .clone()
}

fn mcp_headers_request(tool: &str, parameters: Value, arguments: Value) -> Value {
    json!({"type": "mcp_headers", "tool": tool, "parameters": parameters, "arguments": arguments})
}

fn mcp_headers_call(request: &Value) -> (String, Value) {
    let doc = call_json(&serde_json::to_vec(request).unwrap());
    let parsed = serde_json::from_str(&doc).unwrap();
    (doc, parsed)
}

fn recomputed_headers(request: &Value) -> Value {
    let (doc, parsed) = mcp_headers_call(request);
    parsed
        .get("ok")
        .unwrap_or_else(|| panic!("mcp_headers rejected: {doc}"))
        .clone()
}

fn mcp_headers_error(request: &Value) -> String {
    let (doc, parsed) = mcp_headers_call(request);
    assert_eq!(parsed["error"]["kind"], "invalid_input", "{doc}");
    parsed["error"]["message"].as_str().unwrap().to_owned()
}

fn mcp_tool(tool: &str, parameters: Value) -> Value {
    json!({"mcp": {"server": SERVER, "tool": tool}, "description": "Find", "parameters": parameters})
}

fn code_tool(name: &str) -> Value {
    json!({"name": name, "description": "Code", "parameters": {"type": "object"}})
}

fn start(tools: Vec<Value>, servers: Value) -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": "gpt-5.5",
            "instructions": "be brief",
            "tools": tools,
            "runtime": {},
            "mcp_servers": servers,
        },
        "input": "hi",
    })
}

fn granting(mut start: Value, targets: &[&str]) -> Value {
    let allow: Vec<Value> = targets
        .iter()
        .map(|target| json!({"tool": target}))
        .collect();
    start["agent"]["permissions"] = json!({"allow": allow, "deny": []});
    start
}

fn handle(run: &mut Run, input: &Value) -> (String, Value) {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    let parsed = serde_json::from_str(&doc).unwrap();
    (doc, parsed)
}

fn send(run: &mut Run, input: &Value) -> Value {
    let (doc, parsed) = handle(run, input);
    parsed
        .get("ok")
        .unwrap_or_else(|| panic!("input rejected: {doc}"))
        .clone()
}

fn start_error(input: &Value) -> String {
    let (doc, parsed) = handle(&mut Run::new(), input);
    assert_eq!(parsed["error"]["kind"], "invalid_input", "{doc}");
    parsed["error"]["message"].as_str().unwrap().to_owned()
}

fn effects(ok: &Value) -> Vec<Value> {
    ok["effects"].as_array().unwrap().clone()
}

fn model_call_seq(ok: &Value) -> u64 {
    let [effect] = effects(ok).try_into().unwrap_or_else(|_| panic!("{ok}"));
    assert_eq!(effect["type"], "model_call", "{ok}");
    effect["seq"].as_u64().unwrap()
}

fn request(ok: &Value) -> Value {
    let effect = effects(ok)
        .into_iter()
        .find(|effect| effect["type"] == "model_call")
        .unwrap_or_else(|| panic!("no model call: {ok}"));
    serde_json::from_str(effect["request"].as_str().unwrap()).unwrap()
}

fn calls(effect: u64, calls: &[(&str, &str, Value)]) -> Value {
    let content: Vec<Value> = calls
        .iter()
        .map(|(id, name, arguments)| {
            json!({"type": "tool_call", "id": id, "name": name, "arguments": arguments})
        })
        .collect();
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn call_once(start: Value, tool: &str, arguments: Value) -> Value {
    let mut run = Run::new();
    let started = send(&mut run, &start);
    send(
        &mut run,
        &calls(model_call_seq(&started), &[("c1", tool, arguments)]),
    )
}

fn last_tool_message(ok: &Value) -> String {
    let messages = request(ok)["messages"].as_array().unwrap().clone();
    let last = messages.last().unwrap();
    assert_eq!(last["role"], "tool", "{ok}");
    last["content"].as_str().unwrap().to_owned()
}

fn header_map(headers: Vec<(String, String)>) -> BTreeMap<String, String> {
    headers.into_iter().collect()
}

fn expected_headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|&(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

#[test]
fn exposed_name_maps_and_bounds() {
    assert_eq!(exposed_name("srv", "a.b/c"), Ok("srv__a_b_c".to_owned()));
    assert_eq!(
        exposed_name("srv", "naïve-tool_1"),
        Ok("srv__na_ve-tool_1".to_owned())
    );
    let fitting = "t".repeat(EXPOSED_NAME_MAX_LEN - "srv__".len());
    assert_eq!(exposed_name("srv", &fitting), Ok(format!("srv__{fitting}")));
    assert!(exposed_name("srv", &format!("{fitting}t")).is_err());
}

#[test]
fn listing_drops_bad_tools_keeps_rest() {
    let dotted = format!("{}.x", "a".repeat(TOOL_NAME_MAX_CHARS - 2));
    let too_long = "a".repeat(TOOL_NAME_MAX_CHARS + 1);
    let oversized_description = "d".repeat(DESCRIPTION_MAX_BYTES + 1);
    let tools = [
        json!({
            "name": "search",
            "description": "Find",
            "inputSchema": query_schema(),
            "annotations": {"readOnlyHint": true},
        }),
        json!({"name": 5, "inputSchema": query_schema()}),
        json!({"name": too_long, "inputSchema": query_schema()}),
        json!({"name": "list", "inputSchema": {"type": "array"}}),
        json!({"name": "deep", "inputSchema": schema_of_depth(PAYLOAD_DEPTH_MAX + 1)}),
        json!({"name": "long", "description": oversized_description, "inputSchema": query_schema()}),
        json!({"name": "num", "inputSchema": invalid_annotation_schemas()[0]}),
        json!({
            "name": dotted,
            "description": "d".repeat(DESCRIPTION_MAX_BYTES),
            "inputSchema": schema_of_depth(PAYLOAD_DEPTH_MAX),
        }),
        json!({"name": "bare", "inputSchema": query_schema()}),
    ];

    let ok = listing(&tools);

    assert_eq!(
        ok["tools"],
        json!([
            {"description": "Find", "mcp": {"server": SERVER, "tool": "search"}, "parameters": query_schema()},
            {
                "description": "d".repeat(DESCRIPTION_MAX_BYTES),
                "mcp": {"server": SERVER, "tool": dotted},
                "parameters": schema_of_depth(PAYLOAD_DEPTH_MAX),
            },
            {"description": "", "mcp": {"server": SERVER, "tool": "bare"}, "parameters": query_schema()},
        ])
    );
    let dropped: Vec<(u64, Option<&str>, &str)> = ok["dropped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|dropped| {
            (
                dropped["index"].as_u64().unwrap(),
                dropped.get("tool").map(|tool| tool.as_str().unwrap()),
                dropped["problem"].as_str().unwrap(),
            )
        })
        .collect();
    let expected = [
        (1, None, "tools[1].name: "),
        (2, Some(too_long.as_str()), "tools[2].name: "),
        (3, Some("list"), "tools[3].inputSchema.type: "),
        (4, Some("deep"), "tools[4].inputSchema: "),
        (5, Some("long"), "tools[5].description: "),
        (
            6,
            Some("num"),
            "tools[6].inputSchema.properties.p.x-mcp-header: ",
        ),
    ];
    assert_eq!(dropped.len(), expected.len(), "{ok}");
    for ((index, tool, problem), (expected_index, expected_tool, path)) in
        dropped.iter().zip(expected)
    {
        assert_eq!((*index, *tool), (expected_index, expected_tool));
        assert!(problem.starts_with(path), "{problem}");
        assert!(!problem.contains("dd"), "{problem}");
    }
}

#[test]
fn header_values_encoded() {
    let cases = [
        ("us-west1", "us-west1"),
        ("~ok ok!", "~ok ok!"),
        ("a\r\nb", "=?base64?YQ0KYg==?="),
        (" padded", "=?base64?IHBhZGRlZA==?="),
        ("padded ", "=?base64?cGFkZGVkIA==?="),
        ("Hello, 世界", "=?base64?SGVsbG8sIOS4lueVjA==?="),
        ("\u{7f}", "=?base64?fw==?="),
        ("tab\there", "=?base64?dGFiCWhlcmU=?="),
        ("=?base64?literal?=", "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="),
        ("=?base64?literal", "=?base64?literal"),
    ];
    for (text, expected) in cases {
        assert_eq!(header_value(text), expected, "{text:?}");
    }

    let plan = header_plan(&header_schema(), &Path::Root).unwrap();
    let full = json!({
        "region": " eu ",
        "limit": MAX_SAFE_INTEGER,
        "dry": false,
        "note": null,
        "filter": {"owner": "me"},
    });
    assert_eq!(
        header_map(headers(&plan, "search", &full).unwrap()),
        expected_headers(&[
            ("Mcp-Method", "tools/call"),
            ("Mcp-Name", "search"),
            ("Mcp-Param-Dry", "false"),
            ("Mcp-Param-Limit", "9007199254740991"),
            ("Mcp-Param-Owner", "me"),
            ("Mcp-Param-Region", "=?base64?IGV1IA==?="),
        ])
    );
    assert_eq!(
        header_map(headers(&plan, "search", &json!({"dry": true})).unwrap()),
        expected_headers(&[
            ("Mcp-Method", "tools/call"),
            ("Mcp-Name", "search"),
            ("Mcp-Param-Dry", "true"),
        ])
    );
    let lowest_safe = -(MAX_SAFE_INTEGER as i64);
    let lowest = header_map(headers(&plan, "search", &json!({"limit": lowest_safe})).unwrap());
    assert_eq!(lowest["Mcp-Param-Limit"], lowest_safe.to_string());
    for unsafe_integer in [json!(MAX_SAFE_INTEGER + 1), json!(lowest_safe - 1)] {
        let problem = headers(&plan, "search", &json!({"limit": unsafe_integer})).unwrap_err();
        assert!(problem.starts_with("arguments.limit: "), "{problem}");
        assert!(!problem.contains(&unsafe_integer.to_string()), "{problem}");
    }
}

#[test]
fn mcp_name_header_encoded() {
    let plan = header_plan(&json!({"type": "object"}), &Path::Root).unwrap();
    for (tool, expected) in [
        ("a\r\nb", "=?base64?YQ0KYg==?="),
        ("café", "=?base64?Y2Fmw6k=?="),
    ] {
        assert_eq!(
            header_map(headers(&plan, tool, &json!({})).unwrap()),
            expected_headers(&[("Mcp-Method", "tools/call"), ("Mcp-Name", expected)])
        );
    }
}

#[test]
fn annotation_rules() {
    let invalid = invalid_annotation_schemas();
    let valid = [
        json!({"type": "object", "properties": {"x-mcp-header": {"type": "string"}}}),
        header_schema(),
    ];
    let tools: Vec<Value> = invalid
        .iter()
        .chain(&valid)
        .enumerate()
        .map(|(index, schema)| json!({"name": format!("t{index}"), "inputSchema": schema}))
        .collect();

    let ok = listing(&tools);

    let dropped: Vec<u64> = ok["dropped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|dropped| dropped["index"].as_u64().unwrap())
        .collect();
    assert_eq!(
        dropped,
        (0..invalid.len() as u64).collect::<Vec<_>>(),
        "{ok}"
    );
    assert_eq!(ok["tools"].as_array().unwrap().len(), valid.len(), "{ok}");
    for schema in invalid {
        let message = start_error(&start(vec![mcp_tool("t", schema)], json!([SERVER])));
        assert!(
            message.starts_with("agent.tools[0].parameters"),
            "{message}"
        );
    }
}

#[test]
fn input_schema_byte_cap() {
    let fitting = schema_of_bytes(INPUT_SCHEMA_MAX_BYTES);
    let oversized = schema_of_bytes(INPUT_SCHEMA_MAX_BYTES + 1);
    let tools = [
        json!({"name": "huge", "inputSchema": oversized}),
        json!({"name": "fits", "inputSchema": fitting}),
        json!({"name": "search", "inputSchema": query_schema()}),
    ];

    let ok = listing(&tools);

    assert_eq!(
        ok["dropped"],
        json!([{
            "index": 0,
            "tool": "huge",
            "problem": "tools[0].inputSchema: must be at most 65536 bytes",
        }])
    );
    let listed: Vec<&str> = ok["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["mcp"]["tool"].as_str().unwrap())
        .collect();
    assert_eq!(listed, ["fits", "search"]);

    let message = start_error(&start(
        vec![mcp_tool(
            "huge",
            schema_of_bytes(INPUT_SCHEMA_MAX_BYTES + 1),
        )],
        json!([SERVER]),
    ));
    assert_eq!(
        message,
        "agent.tools[0].parameters: must be at most 65536 bytes"
    );
}

#[test]
fn mcp_spec_in_start() {
    let message = start_error(&start(
        vec![mcp_tool("search", query_schema())],
        json!(["other"]),
    ));
    assert!(
        message.starts_with("agent.tools[0].mcp.server: "),
        "{message}"
    );

    let message = start_error(&start(
        vec![
            code_tool("docs__search"),
            mcp_tool("search", query_schema()),
        ],
        json!([SERVER]),
    ));
    assert!(message.contains("duplicate tool name"), "{message}");

    let long_tool = "t".repeat(EXPOSED_NAME_MAX_LEN);
    let message = start_error(&start(
        vec![mcp_tool(&long_tool, query_schema())],
        json!([SERVER]),
    ));
    assert!(
        message.starts_with("agent.tools[0].mcp.tool: "),
        "{message}"
    );

    let mut oversized = mcp_tool("search", query_schema());
    oversized["description"] = json!("d".repeat(DESCRIPTION_MAX_BYTES + 1));
    let message = start_error(&start(vec![oversized], json!([SERVER])));
    assert!(
        message.starts_with("agent.tools[0].description: "),
        "{message}"
    );

    for servers in [json!(["b", "a"]), json!(["a", "a"]), json!(["a_b"])] {
        let message = start_error(&start(Vec::new(), servers));
        assert!(message.starts_with("agent.mcp_servers"), "{message}");
    }

    let tools = |count: usize| {
        (0..count)
            .map(|index| code_tool(&format!("t{index}")))
            .collect()
    };
    send(&mut Run::new(), &start(tools(MAX_TOOLS), json!([])));
    let message = start_error(&start(tools(MAX_TOOLS + 1), json!([])));
    assert!(message.starts_with("agent.tools: "), "{message}");

    let version_0_agent = |tools: Value, extra: Option<Value>| {
        let mut agent =
            json!({"name": "a", "model": "m", "instructions": "be brief", "tools": tools});
        if let Some(servers) = extra {
            agent["mcp_servers"] = servers;
        }
        json!({"type": "start", "run_id": "r1", "agent": agent, "input": "hi"})
    };
    let message = start_error(&version_0_agent(json!([]), Some(json!([SERVER]))));
    assert_eq!(message, format!("agent.mcp_servers: {REQUIRES_V1}"));
    let message = start_error(&version_0_agent(
        json!([mcp_tool("search", query_schema())]),
        None,
    ));
    assert_eq!(message, format!("agent.tools[0].mcp: {REQUIRES_V1}"));
}

#[test]
fn effect_carries_mcp_headers() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &granting(
            start(
                vec![code_tool("add"), mcp_tool("files.search", header_schema())],
                json!([SERVER]),
            ),
            &["add", SERVER_WILDCARD],
        ),
    );
    let arguments = json!({"region": "eu\r\n", "limit": 5, "filter": {"owner": "me"}});

    let ok = send(
        &mut run,
        &calls(
            model_call_seq(&started),
            &[
                ("c1", "add", json!({})),
                ("c2", "docs__files_search", arguments.clone()),
            ],
        ),
    );

    let effects = effects(&ok);
    assert_eq!(effects.len(), 2, "{ok}");
    let code_keys: Vec<&String> = effects[0].as_object().unwrap().keys().collect();
    assert_eq!(
        code_keys,
        ["arguments", "call_id", "key", "seq", "tool", "type"]
    );
    let plan = header_plan(&header_schema(), &Path::Root).unwrap();
    let expected: serde_json::Map<String, Value> = headers(&plan, "files.search", &arguments)
        .unwrap()
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    assert_eq!(effects[1]["type"], "tool_call");
    assert_eq!(effects[1]["tool"], "docs__files_search");
    assert_eq!(
        effects[1]["mcp"],
        json!({"server": SERVER, "tool": "files.search", "headers": expected})
    );
}

#[test]
fn mcp_headers_adds_header_of_new_annotation() {
    let relisted = json!({
        "type": "object",
        "properties": {"region": {"type": "string", "x-mcp-header": "Region"}},
    });

    let ok = recomputed_headers(&mcp_headers_request(
        "search",
        relisted,
        json!({"region": "eu"}),
    ));

    assert_eq!(
        ok,
        json!({"headers": {
            "Mcp-Method": "tools/call",
            "Mcp-Name": "search",
            "Mcp-Param-Region": "eu",
        }})
    );
}

#[test]
fn mcp_headers_equal_tool_called_effect_headers() {
    let arguments = json!({
        "region": "eu",
        "limit": 5,
        "dry": true,
        "note": "n",
        "filter": {"owner": "me"},
    });
    let called = call_once(
        granting(
            start(vec![mcp_tool("search", header_schema())], json!([SERVER])),
            &[SERVER_WILDCARD],
        ),
        "docs__search",
        arguments.clone(),
    );
    let effect_headers = effects(&called)[0]["mcp"]["headers"].clone();

    let ok = recomputed_headers(&mcp_headers_request("search", header_schema(), arguments));

    assert_eq!(effect_headers.as_object().unwrap().len(), 7, "{called}");
    assert_eq!(ok, json!({"headers": effect_headers}));
}

#[test]
fn mcp_headers_skip_null_and_absent_arguments() {
    let ok = recomputed_headers(&mcp_headers_request(
        "search",
        header_schema(),
        json!({"region": "eu", "note": null}),
    ));

    assert_eq!(
        ok,
        json!({"headers": {
            "Mcp-Method": "tools/call",
            "Mcp-Name": "search",
            "Mcp-Param-Region": "eu",
        }})
    );
}

#[test]
fn mcp_headers_encode_unsafe_value() {
    let ok = recomputed_headers(&mcp_headers_request(
        "search",
        header_schema(),
        json!({"region": "eu\r\nX-Evil: 1"}),
    ));

    assert_eq!(
        ok["headers"]["Mcp-Param-Region"],
        "=?base64?ZXUNClgtRXZpbDogMQ==?="
    );
    for value in ok["headers"].as_object().unwrap().values() {
        let value = value.as_str().unwrap();
        assert!(!value.contains(['\r', '\n']), "{value:?}");
    }
}

#[test]
fn mcp_headers_reject_wrong_argument_type() {
    let message = mcp_headers_error(&mcp_headers_request(
        "search",
        header_schema(),
        json!({"limit": "ten"}),
    ));

    assert!(
        message.starts_with("arguments: arguments.limit: "),
        "{message}"
    );
}

#[test]
fn mcp_headers_reject_invalid_annotation() {
    for schema in invalid_annotation_schemas() {
        let message = mcp_headers_error(&mcp_headers_request("search", schema, json!({})));

        assert!(message.starts_with("parameters."), "{message}");
    }
}

#[test]
fn mcp_headers_reject_unknown_key() {
    let mut request = mcp_headers_request("search", header_schema(), json!({}));
    request["server"] = json!(SERVER);

    let message = mcp_headers_error(&request);

    assert!(message.starts_with("server: "), "{message}");
}

#[test]
fn mcp_headers_reject_tool_name_out_of_bounds() {
    let request = |tool: &str| mcp_headers_request(tool, header_schema(), json!({}));
    for tool in [String::new(), "t".repeat(TOOL_NAME_MAX_CHARS + 1)] {
        let message = mcp_headers_error(&request(&tool));

        assert!(message.starts_with("tool: "), "{message}");
    }

    let longest = "t".repeat(TOOL_NAME_MAX_CHARS);
    let ok = recomputed_headers(&request(&longest));
    assert_eq!(ok["headers"]["Mcp-Name"], longest);
}

#[test]
fn mcp_headers_reject_missing_member() {
    for member in ["tool", "parameters", "arguments"] {
        let mut request = mcp_headers_request("search", header_schema(), json!({}));
        request.as_object_mut().unwrap().remove(member);

        let message = mcp_headers_error(&request);

        assert_eq!(message, format!("{member}: is required"));
    }
}

#[test]
fn out_of_range_int_rejected_call() {
    let ok = call_once(
        granting(
            start(vec![mcp_tool("search", header_schema())], json!([SERVER])),
            &[SERVER_WILDCARD],
        ),
        "docs__search",
        json!({"limit": MAX_SAFE_INTEGER + 1}),
    );

    assert!(
        effects(&ok)
            .iter()
            .all(|effect| effect["type"] == "model_call"),
        "{ok}"
    );
    let message = last_tool_message(&ok);
    assert!(
        message.starts_with(r#"{"error":"Invalid tool arguments: arguments.limit: "#),
        "{message}"
    );
}

#[test]
fn check_external_skips_unknown_keywords() {
    let parameters = json!({
        "type": "object",
        "$comment": "c",
        "properties": {"q": {"type": "string", "format": "uri", "pattern": "^a"}},
    });
    let begin = || {
        granting(
            start(
                vec![mcp_tool("search", parameters.clone())],
                json!([SERVER]),
            ),
            &[SERVER_WILDCARD],
        )
    };
    let started = send(&mut Run::new(), &begin());
    assert_eq!(
        request(&started)["tools"][0]["function"]["parameters"],
        parameters
    );

    let rejected = call_once(begin(), "docs__search", json!({"q": 5}));
    assert_eq!(
        last_tool_message(&rejected),
        r#"{"error":"Invalid tool arguments: arguments.q: must be string"}"#
    );

    let accepted = call_once(begin(), "docs__search", json!({"q": "zzz"}));
    assert_eq!(effects(&accepted)[0]["type"], "tool_call", "{accepted}");
}
