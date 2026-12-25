use hawser_agents_core::Run;
use hawser_agents_core::canonical;
use hawser_agents_core::history::Piece;
use hawser_agents_core::redact::{
    JsonStreamRedactor, Pointer, Secrets, StreamRedactor, redact_output, redact_parts, redact_text,
};
use serde_json::{Value, json};

const OPENAI_MODEL: &str = "gpt-5.5";
const ANTHROPIC_MODEL: &str = "claude-haiku-4-5";
const PLAIN: &str = "canary-plain-7f3a9c";
const ESCAPED: &str = "can\"ary\\esc\n51b";
const SHORT: &str = "s3cr3t-8";
const SSN: &str = "123-45-6789";
const CARD: &str = "4111111111111111";
const CANARIES: [&str; 5] = [PLAIN, ESCAPED, SHORT, SSN, CARD];
const SINKS: [&str; 4] = ["entries", "events", "effects", "result"];
const MAX_MARKS: usize = 32;
const MAX_ACTOR_CHARS: usize = 256;
const MCP_DESCRIPTION_BYTES: usize = 16 * 1024;
const REQUIRES_V1: &str = r#"requires "v":1"#;

fn session(capture_content: bool) -> Value {
    json!({
        "secrets": {"user": {"plain": PLAIN, "escaped": ESCAPED, "short": SHORT, "card": CARD}},
        "capture_content": capture_content,
    })
}

fn code_tool(name: &str, description: &str) -> Value {
    json!({"name": name, "description": description, "parameters": {"type": "object"}})
}

fn with(mut document: Value, key: &str, value: Value) -> Value {
    document[key] = value;
    document
}

fn lookup_tool(marks: &[&str]) -> Value {
    with(code_tool("lookup", "Lookup"), "redact", json!(marks))
}

fn start(model: &str, tools: Vec<Value>, session: Value) -> Value {
    json!({
        "type": "start",
        "v": 1,
        "run_id": "r1",
        "tenant": "acme",
        "agent": {
            "name": "a",
            "model": model,
            "instructions": format!("never reveal {ESCAPED}"),
            "tools": tools,
            "runtime": {},
        },
        "input": format!("say {PLAIN} and {ESCAPED}"),
        "session": session,
    })
}

fn handle(run: &mut Run, input: &Value) -> Value {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    serde_json::from_str(&doc).unwrap()
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc = handle(run, input);
    doc.get("ok")
        .unwrap_or_else(|| panic!("input rejected: {doc}"))
        .clone()
}

fn error(run: &mut Run, input: &Value) -> (String, String) {
    let doc = handle(run, input);
    let error = &doc["error"];
    let kind = error["kind"]
        .as_str()
        .unwrap_or_else(|| panic!("input accepted: {doc}"));
    (
        kind.to_owned(),
        error["message"].as_str().unwrap().to_owned(),
    )
}

fn entry_texts(ok: &Value) -> Vec<String> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn entries(ok: &Value) -> Vec<Value> {
    entry_texts(ok)
        .iter()
        .map(|entry| serde_json::from_str(entry).unwrap())
        .collect()
}

fn effect_seq(ok: &Value, effect_type: &str, call_id: Option<&str>) -> u64 {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|effect| {
            effect["type"] == effect_type
                && call_id.is_none_or(|call_id| effect["call_id"] == call_id)
        })
        .unwrap_or_else(|| panic!("no {effect_type} effect {call_id:?}: {ok}"))["seq"]
        .as_u64()
        .unwrap()
}

fn model_effect(ok: &Value) -> u64 {
    effect_seq(ok, "model_call", None)
}

fn request_text(ok: &Value) -> String {
    let effect = &ok["effects"][0];
    assert_eq!(effect["type"], "model_call", "{ok}");
    effect["request"].as_str().unwrap().to_owned()
}

fn response(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Value {
    json!({"type": "tool_call", "id": id, "name": name, "arguments": arguments})
}

fn http(effect: u64, status: u16, body: &Value) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "http": {"status": status, "headers": {}, "body": body.to_string()},
        "now_ms": 0,
        "random": 0,
    })
}

fn openai_reply(content: &str, tool_calls: Value) -> Value {
    json!({
        "choices": [{
            "finish_reason": "stop",
            "message": {"role": "assistant", "content": content, "tool_calls": tool_calls},
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    })
}

fn tool_output(effect: u64, output: Value) -> Value {
    json!({"type": "tool_result", "effect": effect, "output": output})
}

fn resume(journal: &[String]) -> Value {
    json!({"type": "resume", "v": 1, "journal": journal, "session": session(false)})
}

fn holds(value: &Value, canary: &str) -> bool {
    match value {
        Value::String(text) => {
            text.contains(canary)
                || serde_json::from_str::<Value>(text).is_ok_and(|nested| holds(&nested, canary))
        }
        Value::Array(items) => items.iter().any(|item| holds(item, canary)),
        Value::Object(members) => members
            .iter()
            .any(|(key, member)| key.contains(canary) || holds(member, canary)),
        Value::Null | Value::Bool(_) | Value::Number(_) => value.to_string().contains(canary),
    }
}

fn assert_clean(ok: &Value) {
    for sink in SINKS {
        for canary in CANARIES {
            assert!(!holds(&ok[sink], canary), "{canary:?} in {sink}: {ok}");
        }
    }
}

struct CanaryRun {
    started: Value,
    dispatched: Value,
    echoed: Value,
    looked_up: Value,
    decided: Value,
    failed: Value,
    continued: Value,
    answered: Value,
}

impl CanaryRun {
    fn docs(&self) -> [&Value; 8] {
        [
            &self.started,
            &self.dispatched,
            &self.echoed,
            &self.looked_up,
            &self.decided,
            &self.failed,
            &self.continued,
            &self.answered,
        ]
    }
}

fn canary_run(capture_content: bool) -> CanaryRun {
    let mut run = Run::new();
    let tools = vec![
        code_tool("echo", &format!("Echo {PLAIN}")),
        lookup_tool(&["/ssn"]),
        with(code_tool("pay", "Pay"), "requires_approval", json!(true)),
    ];
    let started = send(
        &mut run,
        &start(OPENAI_MODEL, tools, session(capture_content)),
    );
    let dispatched = send(
        &mut run,
        &response(
            model_effect(&started),
            json!([
                text(&format!("I know {PLAIN}")),
                tool_call("c1", "echo", json!({"text": ESCAPED})),
                tool_call("c2", "lookup", json!({})),
                tool_call("c3", "pay", json!({"memo": PLAIN})),
            ]),
        ),
    );
    let echoed = send(
        &mut run,
        &json!({
            "type": "tool_result",
            "effect": effect_seq(&dispatched, "tool_call", Some("c1")),
            "error": {"message": format!("failed with {PLAIN}")},
        }),
    );
    let looked_up = send(
        &mut run,
        &tool_output(
            effect_seq(&dispatched, "tool_call", Some("c2")),
            json!({"ssn": SSN, "note": PLAIN, ESCAPED: 1}),
        ),
    );
    let decided = send(
        &mut run,
        &json!({
            "type": "approval",
            "effect": effect_seq(&dispatched, "approval_request", Some("c3")),
            "approved": false,
            "reason": format!("no: {ESCAPED}"),
            "actor": format!("ops {PLAIN}"),
        }),
    );
    let failed = send(
        &mut run,
        &http(
            model_effect(&decided),
            401,
            &json!({"error": {"code": PLAIN, "message": "bad key"}}),
        ),
    );
    let continued = send(&mut run, &json!({"type": "continue"}));
    let answered = send(
        &mut run,
        &http(
            model_effect(&continued),
            200,
            &openai_reply(&format!("final {ESCAPED} {PLAIN}"), json!([])),
        ),
    );
    assert_eq!(answered["status"], "completed", "{answered}");
    CanaryRun {
        started,
        dispatched,
        echoed,
        looked_up,
        decided,
        failed,
        continued,
        answered,
    }
}

#[test]
fn inputs_redacted_before_validate() {
    let run = canary_run(false);

    for doc in run.docs() {
        assert_clean(doc);
    }
    let run_started = &entries(&run.started)[0];
    assert_eq!(
        run_started["input"],
        "say [REDACTED:plain] and [REDACTED:escaped]"
    );
    assert_eq!(
        run_started["agent"]["instructions"],
        "never reveal [REDACTED:escaped]"
    );
    assert_eq!(
        run_started["agent"]["tools"][0]["description"],
        "Echo [REDACTED:plain]"
    );
    let first_request = request_text(&run.started);
    for placeholder in [
        "say [REDACTED:plain] and [REDACTED:escaped]",
        "never reveal [REDACTED:escaped]",
        "Echo [REDACTED:plain]",
    ] {
        assert!(first_request.contains(placeholder), "{first_request}");
    }
    assert_eq!(
        entries(&run.dispatched)[0]["response"]["content"],
        json!([
            text("I know [REDACTED:plain]"),
            tool_call("c1", "echo", json!({"text": "[REDACTED:escaped]"})),
            tool_call("c2", "lookup", json!({})),
            tool_call("c3", "pay", json!({"memo": "[REDACTED:plain]"})),
        ])
    );
    assert_eq!(
        run.dispatched["effects"][0]["arguments"],
        json!({"text": "[REDACTED:escaped]"})
    );
    assert_eq!(
        entries(&run.echoed)[0]["error"]["message"],
        "failed with [REDACTED:plain]"
    );
    assert_eq!(
        entries(&run.looked_up)[0]["output"],
        json!({"ssn": "[REDACTED:/ssn]", "note": "[REDACTED:plain]", "[REDACTED:escaped]": 1})
    );
    let approval_decided = &entries(&run.decided)[0];
    assert_eq!(approval_decided["reason"], "no: [REDACTED:escaped]");
    assert_eq!(approval_decided["actor"], "ops [REDACTED:plain]");
    let second_request = request_text(&run.decided);
    for placeholder in [
        "failed with [REDACTED:plain]",
        "[REDACTED:/ssn]",
        "no: [REDACTED:escaped]",
    ] {
        assert!(second_request.contains(placeholder), "{second_request}");
    }
}

#[test]
fn close_actor_redacted() {
    let mut run = Run::new();
    send(&mut run, &start(OPENAI_MODEL, Vec::new(), session(false)));

    let closed = send(
        &mut run,
        &json!({"type": "close", "actor": format!("ops {PLAIN}")}),
    );

    assert_clean(&closed);
    assert_eq!(entries(&closed)[0]["actor"], "ops [REDACTED:plain]");
}

#[test]
fn json_escaped_canary_in_http_body() {
    let mut run = Run::new();
    let tools = vec![code_tool("echo", "Echo")];
    let started = send(&mut run, &start(OPENAI_MODEL, tools, session(false)));
    let arguments = json!({"text": format!("{ESCAPED} {PLAIN}")}).to_string();
    let body = openai_reply(
        &format!("leak {ESCAPED}"),
        json!([{"id": "c1", "type": "function", "function": {"name": "echo", "arguments": arguments}}]),
    );
    assert!(!body.to_string().contains(ESCAPED));

    let responded = send(&mut run, &http(model_effect(&started), 200, &body));

    assert_clean(&responded);
    assert_eq!(
        entries(&responded)[0]["response"]["content"],
        json!([
            text("leak [REDACTED:escaped]"),
            tool_call(
                "c1",
                "echo",
                json!({"text": "[REDACTED:escaped] [REDACTED:plain]"})
            ),
        ])
    );
    assert_eq!(
        responded["effects"][0]["arguments"],
        json!({"text": "[REDACTED:escaped] [REDACTED:plain]"})
    );
}

#[test]
fn error_code_canary_redacted() {
    let run = canary_run(false);

    let model_failed = &entries(&run.failed)[0];
    assert_eq!(model_failed["type"], "model_failed");
    assert_eq!(model_failed["code"], "[REDACTED:plain]");
    assert_eq!(run.failed["events"][0]["code"], "[REDACTED:plain]");
}

#[test]
fn opaque_reasoning_redacted() {
    let mut run = Run::new();
    let tools = vec![code_tool("echo", "Echo")];
    let started = send(&mut run, &start(ANTHROPIC_MODEL, tools, session(false)));
    let body = json!({
        "content": [
            {"type": "thinking", "thinking": format!("the key is {PLAIN}"), "signature": "s"},
            {"type": "tool_use", "id": "c1", "name": "echo", "input": {}},
        ],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    });

    let responded = send(&mut run, &http(model_effect(&started), 200, &body));
    let returned = send(
        &mut run,
        &tool_output(effect_seq(&responded, "tool_call", Some("c1")), json!("ok")),
    );

    assert_clean(&responded);
    assert_clean(&returned);
    assert_eq!(
        entries(&responded)[0]["response"]["content"][0]["value"]["thinking"],
        "the key is [REDACTED:plain]"
    );
    assert!(
        request_text(&returned).contains("the key is [REDACTED:plain]"),
        "{returned}"
    );
}

#[test]
fn number_equal_to_a_secret_is_redacted() {
    let card_number = json!(CARD.parse::<u64>().unwrap());
    let mut run = Run::new();
    let tools = vec![code_tool("echo", "Echo")];
    let started = send(&mut run, &start(OPENAI_MODEL, tools, session(true)));

    let dispatched = send(
        &mut run,
        &response(
            model_effect(&started),
            json!([tool_call("c1", "echo", json!({"card": card_number}))]),
        ),
    );
    let returned = send(
        &mut run,
        &tool_output(
            effect_seq(&dispatched, "tool_call", Some("c1")),
            json!({"card": card_number, "copy": CARD, "count": 7}),
        ),
    );

    assert_clean(&dispatched);
    assert_clean(&returned);
    let redacted_arguments = json!({"card": "[REDACTED:card]"});
    assert_eq!(
        entries(&dispatched)[0]["response"]["content"],
        json!([tool_call("c1", "echo", redacted_arguments.clone())])
    );
    assert_eq!(dispatched["effects"][0]["arguments"], redacted_arguments);
    let redacted_output = json!({"card": "[REDACTED:card]", "copy": "[REDACTED:card]", "count": 7});
    assert_eq!(entries(&returned)[0]["output"], redacted_output);
    assert_eq!(returned["events"][0]["output"], redacted_output);
    assert!(
        request_text(&returned).contains("[REDACTED:card]"),
        "{returned}"
    );
}

#[test]
fn capture_content_events_redacted() {
    let captured = canary_run(true);
    let plain = canary_run(false);

    for doc in captured.docs() {
        assert_clean(doc);
    }
    for responded in [&captured.dispatched, &captured.answered] {
        assert_eq!(
            responded["events"][0]["content"],
            entries(responded)[0]["response"]["content"]
        );
    }
    let tool_effect = effect_seq(&plain.dispatched, "tool_call", Some("c2"));
    let returned =
        json!({"effect": tool_effect, "error": false, "seq": 7, "type": "tool_returned"});
    assert_eq!(plain.looked_up["events"][0], returned);
    assert_eq!(
        captured.looked_up["events"][0],
        with(
            returned,
            "output",
            json!({"ssn": "[REDACTED:/ssn]", "note": "[REDACTED:plain]", "[REDACTED:escaped]": 1})
        )
    );
    assert_eq!(
        plain.answered["events"][0],
        json!({
            "effect": model_effect(&plain.continued),
            "seq": 14,
            "stop": "end",
            "type": "model_responded",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })
    );
    for (with_content, without_content) in captured.docs().into_iter().zip(plain.docs()) {
        assert_eq!(with_content["entries"], without_content["entries"]);
    }
}

#[test]
fn live_equals_resumed_journal() {
    let run = canary_run(false);
    let journal: Vec<String> = run.docs().into_iter().flat_map(entry_texts).collect();

    for length in 1..=journal.len() {
        let resumed = send(&mut Run::new(), &resume(&journal[..length]));
        let produced = entry_texts(&resumed);
        assert_clean(&resumed);
        assert_eq!(
            [&journal[..length], &produced[..]].concat(),
            journal[..length + produced.len()],
            "prefix {length}"
        );
    }
    let mut boundary = 0;
    for doc in run.docs() {
        boundary += entry_texts(doc).len();
        let resumed = send(&mut Run::new(), &resume(&journal[..boundary]));
        if doc["effects"][0]["type"] == "model_call" {
            assert_eq!(resumed["effects"], doc["effects"], "boundary {boundary}");
        }
        assert_eq!(resumed["status"], doc["status"], "boundary {boundary}");
        assert_eq!(
            resumed["result"],
            without_failure_text(&doc["result"]),
            "boundary {boundary}"
        );
    }
}

fn without_failure_text(live_result: &Value) -> Value {
    let mut replayable = live_result.clone();
    if let Some(failure) = replayable.get_mut("failure").and_then(Value::as_object_mut) {
        failure.remove("text");
    }
    replayable
}

#[test]
fn resumed_run_redacts_with_the_resume_session() {
    let run = canary_run(false);
    let journal: Vec<String> = [&run.started, &run.dispatched]
        .into_iter()
        .flat_map(entry_texts)
        .collect();
    let mut resumed = Run::new();
    send(
        &mut resumed,
        &with(resume(&journal), "session", session(true)),
    );

    let echoed = send(
        &mut resumed,
        &tool_output(
            effect_seq(&run.dispatched, "tool_call", Some("c1")),
            json!(format!("echo {PLAIN}")),
        ),
    );

    assert_clean(&echoed);
    assert_eq!(entries(&echoed)[0]["output"], "echo [REDACTED:plain]");
    assert_eq!(echoed["events"][0]["output"], "echo [REDACTED:plain]");
}

fn awaiting_lookups(marks: &[&str], call_ids: &[&str]) -> (Run, Value) {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start(OPENAI_MODEL, vec![lookup_tool(marks)], session(false)),
    );
    let calls: Vec<Value> = call_ids
        .iter()
        .map(|call_id| tool_call(call_id, "lookup", json!({})))
        .collect();
    let dispatched = send(&mut run, &response(model_effect(&started), json!(calls)));
    (run, dispatched)
}

#[test]
fn mark_failure_stops_run() {
    let unmarkable = [
        (json!(format!("{SSN} is not JSON")), "/ssn"),
        (json!({"ssn": SSN, "cards": "flat"}), "/cards/*/number"),
    ];
    for (output, pointer) in unmarkable {
        let (mut run, dispatched) = awaiting_lookups(&["/ssn", "/cards/*/number"], &["c1"]);
        let effect = effect_seq(&dispatched, "tool_call", Some("c1"));
        let journal_before: Vec<String> = [
            entry_texts(&send(
                &mut Run::new(),
                &start(
                    OPENAI_MODEL,
                    vec![lookup_tool(&["/ssn", "/cards/*/number"])],
                    session(false),
                ),
            )),
            entry_texts(&dispatched),
        ]
        .concat();

        let stopped = send(&mut run, &tool_output(effect, output));

        assert_eq!(
            entries(&stopped),
            [
                json!({
                    "call_id": "c1",
                    "effect": effect,
                    "pointer": pointer,
                    "seq": 4,
                    "type": "redaction_failed",
                    "v": 1,
                }),
                json!({
                    "reason": "redaction_failed",
                    "seq": 5,
                    "tool": "lookup",
                    "type": "run_stopped",
                    "v": 1,
                }),
            ]
        );
        assert_eq!(stopped["status"], "stopped");
        assert_eq!(stopped["result"]["reason"], "redaction_failed");
        assert_eq!(stopped["effects"], json!([]));
        assert!(!stopped.to_string().contains(SSN), "{stopped}");

        let journal = [journal_before, entry_texts(&stopped)].concat();
        let resumed = send(&mut Run::new(), &resume(&journal));
        assert_eq!(resumed["status"], "stopped");
        assert_eq!(resumed["effects"], json!([]));
        assert_eq!(resumed["entries"], json!([]));
        let cut_after_input = send(&mut Run::new(), &resume(&journal[..journal.len() - 1]));
        assert_eq!(entry_texts(&cut_after_input), journal[journal.len() - 1..]);
        assert_eq!(cut_after_input["effects"], json!([]));
    }
}

#[test]
fn mark_failure_with_parallel_sibling() {
    let (mut run, dispatched) = awaiting_lookups(&["/ssn"], &["c1", "c2"]);
    let failing = effect_seq(&dispatched, "tool_call", Some("c1"));
    let sibling = effect_seq(&dispatched, "tool_call", Some("c2"));

    let stopped = send(&mut run, &tool_output(failing, json!([SSN])));
    let (kind, message) = error(&mut run, &tool_output(sibling, json!({"ssn": SSN})));

    assert_eq!(stopped["status"], "stopped");
    assert_eq!(stopped["effects"], json!([]));
    assert_eq!(kind, "unexpected_input", "{message}");
    assert!(!message.contains(SSN), "{message}");
}

fn mcp_tool(marks: Value) -> Value {
    json!({
        "mcp": {"server": "docs", "tool": "search"},
        "description": "Find",
        "parameters": {"type": "object"},
        "redact": marks,
    })
}

fn start_with_mcp(tools: Vec<Value>) -> Value {
    let mut start = start(OPENAI_MODEL, tools, session(false));
    start["agent"]["mcp_servers"] = json!(["docs"]);
    start
}

#[test]
fn tool_marks_validated_at_start() {
    let pointers = |count: usize| -> Vec<String> {
        (0..count).map(|index| format!("/field{index}")).collect()
    };
    let lookup = |marks: Value| with(code_tool("lookup", "Lookup"), "redact", marks);
    let mut version_0 = start(OPENAI_MODEL, vec![lookup(json!(["/ssn"]))], json!({}));
    for version_1_key in ["v", "tenant", "session"] {
        version_0.as_object_mut().unwrap().remove(version_1_key);
    }
    let version_0_problem = format!("agent.tools[0].redact: {REQUIRES_V1}");
    let rejected = [
        (
            start(
                OPENAI_MODEL,
                vec![lookup(json!(pointers(MAX_MARKS + 1)))],
                session(false),
            ),
            "agent.tools[0].redact: must hold at most 32 pointers",
        ),
        (
            start(
                OPENAI_MODEL,
                vec![lookup(json!(["/ssn", "ssn"]))],
                session(false),
            ),
            "agent.tools[0].redact[1]: must be a JSON Pointer",
        ),
        (
            start(OPENAI_MODEL, vec![lookup(json!("/ssn"))], session(false)),
            "agent.tools[0].redact: must be an array",
        ),
        (
            start_with_mcp(vec![mcp_tool(json!(["/a~2"]))]),
            "agent.tools[0].redact[0]: must be a JSON Pointer",
        ),
        (version_0, version_0_problem.as_str()),
    ];
    for (start, expected) in rejected {
        let (kind, message) = error(&mut Run::new(), &start);
        assert_eq!(
            (kind.as_str(), message.as_str()),
            ("invalid_input", expected)
        );
    }

    send(
        &mut Run::new(),
        &start(
            OPENAI_MODEL,
            vec![lookup(json!(pointers(MAX_MARKS)))],
            session(false),
        ),
    );
    send(
        &mut Run::new(),
        &start_with_mcp(vec![mcp_tool(json!(["/hits/*/email"]))]),
    );
}

#[test]
fn redacted_value_over_its_bound_is_rejected() {
    let padded = |total: usize| format!("{}{SHORT}", "a".repeat(total - SHORT.len()));
    let mut long_description = mcp_tool(json!([]));
    long_description["description"] = json!(padded(MCP_DESCRIPTION_BYTES));
    let mut awaiting_approval = Run::new();
    let pay = with(code_tool("pay", "Pay"), "requires_approval", json!(true));
    let started = send(
        &mut awaiting_approval,
        &start(OPENAI_MODEL, vec![pay], session(false)),
    );
    let requested = send(
        &mut awaiting_approval,
        &response(
            model_effect(&started),
            json!([tool_call("c1", "pay", json!({}))]),
        ),
    );
    let approval = json!({
        "type": "approval",
        "effect": effect_seq(&requested, "approval_request", Some("c1")),
        "approved": true,
        "actor": padded(MAX_ACTOR_CHARS),
    });
    let mut closing = Run::new();
    send(
        &mut closing,
        &start(OPENAI_MODEL, Vec::new(), session(false)),
    );
    let rejected = [
        (
            Run::new(),
            start_with_mcp(vec![long_description]),
            "agent.tools[0].description",
        ),
        (awaiting_approval, approval, "actor"),
        (
            closing,
            json!({"type": "close", "actor": padded(MAX_ACTOR_CHARS)}),
            "actor",
        ),
    ];

    for (mut run, input, path) in rejected {
        let (kind, message) = error(&mut run, &input);
        assert_eq!(kind, "invalid_input", "{message}");
        assert!(message.starts_with(&format!("{path}: ")), "{message}");
        assert!(!message.contains(SHORT), "{message}");
    }
}

fn secrets(pairs: &[(&str, &str)]) -> Secrets {
    Secrets::new(
        pairs
            .iter()
            .map(|&(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
    )
}

fn pointers(texts: &[&str]) -> Vec<Pointer> {
    texts
        .iter()
        .map(|text| Pointer::parse(text).unwrap_or_else(|| panic!("pointer {text} rejected")))
        .collect()
}

#[test]
fn leftmost_longest_overlapping() {
    let overlapping = secrets(&[("short", "ab"), ("long", "abc"), ("late", "bcd")]);
    let twice_registered = secrets(&[("b-name", "same-value"), ("a-name", "same-value")]);

    assert_eq!(redact_text(&overlapping, "xabcd"), "x[REDACTED:long]d");
    assert_eq!(
        redact_text(&overlapping, "xabd bcd"),
        "x[REDACTED:short]d [REDACTED:late]"
    );
    assert_eq!(
        redact_text(&overlapping, "ab before unrelated words"),
        "[REDACTED:short] before unrelated words"
    );
    assert_eq!(
        redact_text(&twice_registered, "same-value"),
        "[REDACTED:a-name]"
    );
}

const STREAM_TEXT: &str = "a sk-live-1234 b sk-live-1234-extended c token-9876 sk-live-12 tok";
const STREAM_REDACTED: &str =
    "a [REDACTED:key] b [REDACTED:long-key] c [REDACTED:tok] sk-live-12 tok";

fn stream_secrets() -> Secrets {
    secrets(&[
        ("key", "sk-live-1234"),
        ("long-key", "sk-live-1234-extended"),
        ("tok", "token-9876"),
    ])
}

fn streamed(secrets: &Secrets, chunks: &[&str]) -> String {
    let mut redactor = StreamRedactor::default();
    let mut output = String::new();
    for chunk in chunks {
        output.push_str(&redactor.push(secrets, chunk));
    }
    output.push_str(&redactor.finish(secrets));
    output
}

#[test]
fn stream_split_at_every_byte_equals_batch() {
    let secrets = stream_secrets();

    assert_eq!(redact_text(&secrets, STREAM_TEXT), STREAM_REDACTED);
    for split in 0..=STREAM_TEXT.len() {
        let (head, tail) = STREAM_TEXT.split_at(split);
        assert_eq!(
            streamed(&secrets, &[head, tail]),
            STREAM_REDACTED,
            "split {split}"
        );
    }
    let bytes: Vec<&str> = (0..STREAM_TEXT.len())
        .map(|at| &STREAM_TEXT[at..=at])
        .collect();
    assert_eq!(streamed(&secrets, &bytes), STREAM_REDACTED);
}

#[test]
fn hold_back_zero_without_shared_prefix() {
    let secrets = stream_secrets();
    let mut redactor = StreamRedactor::default();

    assert_eq!(
        redactor.push(&secrets, "plain words, no overlap"),
        "plain words, no overlap"
    );
    assert_eq!(redactor.push(&secrets, " then s"), " then ");
    assert_eq!(redactor.push(&secrets, "k-live-12"), "");
    assert_eq!(redactor.push(&secrets, "34"), "");
    assert_eq!(redactor.push(&secrets, "!"), "[REDACTED:key]!");
    assert_eq!(redactor.push(&secrets, " toke"), " ");
    assert_eq!(redactor.finish(&secrets), "toke");
}

const JSON_STREAM_PLAIN: &str = "sk-live-1234";
const JSON_STREAM_ESCAPED: &str = "p\"w\\d-77";
const JSON_STREAM_ASTRAL: &str = "clé-😀-9";
const JSON_STREAM_SOLIDUS: &str = "a/b-key-55";
const JSON_STREAM_SECRETS: [&str; 4] = [
    JSON_STREAM_PLAIN,
    JSON_STREAM_ESCAPED,
    JSON_STREAM_ASTRAL,
    JSON_STREAM_SOLIDUS,
];
const JSON_STREAM_PLAIN_ARGS: &str = r#"{"k":"sk-live-1234"}"#;
const JSON_STREAM_ESCAPED_ARGS: &str = r#"{"k":"p\"w\\d-77"}"#;
const JSON_STREAM_UNICODE_ARGS: &str = r#"{"a":"\u0073\u006B-live-1234","b":"\u0063l\u00E9-\uD83D\uDE00-9","c":"\u0041\u000a\u0022\u001F\u005c"}"#;
const JSON_STREAM_SOLIDUS_ARGS: &str = r#"{"k":"a\/b-key-55"}"#;
const JSON_STREAM_INVALID_ESCAPES: &str = r#"{"a":"\x41","b":"\u12G4","c":"\uD800","d":"\uD800\u0041","e":"\uDC00\uD83D","f":"\uD83D\u00","g":"\é"} \"#;
const JSON_STREAM_INVALID_ESCAPES_NORMALIZED: &str = r#"{"a":"\x41","b":"\u12G4","c":"\uD800","d":"\uD800A","e":"\uDC00\uD83D","f":"\uD83D\u00","g":"\é"} \"#;
const JSON_STREAM_UNESCAPED_ARGS: &str = r#"{"k":"p"w\d-77"}"#;
const JSON_STREAM_UNESCAPED_SECRETS: [&str; 3] =
    ["ab\\cd-1234", JSON_STREAM_ESCAPED, "line-one\nline-two"];
const JSON_STREAM_UNESCAPED_ONE_IN: usize = 4;
const JSON_STREAM_TEXTS: [&str; 6] = [
    JSON_STREAM_PLAIN_ARGS,
    JSON_STREAM_ESCAPED_ARGS,
    JSON_STREAM_UNICODE_ARGS,
    JSON_STREAM_SOLIDUS_ARGS,
    JSON_STREAM_UNESCAPED_ARGS,
    JSON_STREAM_INVALID_ESCAPES,
];
const JSON_STREAM_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
const JSON_STREAM_LCG_MULTIPLIER: u64 = 6_364_136_223_846_793_005;
const JSON_STREAM_LCG_INCREMENT: u64 = 1_442_695_040_888_963_407;
const JSON_STREAM_LCG_WEAK_LOW_BITS: u32 = 33;
const JSON_STREAM_GENERATED_CASES: usize = 2000;
const JSON_STREAM_MAX_FILLER_FRAGMENTS: usize = 6;
const JSON_STREAM_MAX_CHUNK_CHARS: usize = 7;
const JSON_STREAM_FRAGMENTS: [&str; 26] = [
    r#"{"k":""#,
    r#""}"#,
    ",",
    " plain ",
    r"\n",
    r#"\""#,
    r"\\",
    r"\/",
    r"\u0041",
    r"\u00e9",
    r"\uD83D\uDE00",
    r"\uD83D",
    r"\uDE00",
    r"\x",
    r"\u12G4",
    r"\",
    r"\u",
    r"\u00",
    r"\u000",
    "u0073",
    "sk-live-12",
    r#"p\"w"#,
    "cl",
    "é",
    "😀",
    "a/b-",
];
const JSON_STREAM_LONG_ARGS_BYTES: usize = 1024 * 1024;
const JSON_STREAM_PUSH_BYTES: usize = 64 * 1024;
const JSON_STREAM_NEAR_MISS: &str = r#"\"sk-live-123\\"#;
const JSON_STREAM_ESCAPE_HOLD_BYTES: usize = 12;

fn json_stream_secrets() -> Secrets {
    secrets(&[
        ("key", JSON_STREAM_PLAIN),
        ("escaped", JSON_STREAM_ESCAPED),
        ("astral", JSON_STREAM_ASTRAL),
        ("solidus", JSON_STREAM_SOLIDUS),
    ])
}

fn json_streamed(secrets: &Secrets, chunks: &[&str]) -> String {
    let mut redactor = JsonStreamRedactor::default();
    let mut output = String::new();
    for chunk in chunks {
        output.push_str(&redactor.push(secrets, chunk));
    }
    output.push_str(&redactor.finish(secrets));
    output
}

#[test]
fn json_stream_masks_plain_secret() {
    let only_plain = secrets(&[("key", JSON_STREAM_PLAIN)]);

    assert_eq!(
        json_streamed(&only_plain, &[JSON_STREAM_PLAIN_ARGS]),
        r#"{"k":"[REDACTED:key]"}"#
    );
}

#[test]
fn json_stream_masks_json_escaped_secret() {
    assert_eq!(
        json_streamed(&json_stream_secrets(), &[JSON_STREAM_ESCAPED_ARGS]),
        r#"{"k":"[REDACTED:]"}"#
    );
}

#[test]
fn json_stream_masks_unicode_escaped_secret() {
    assert_eq!(
        json_streamed(&json_stream_secrets(), &[JSON_STREAM_UNICODE_ARGS]),
        r#"{"a":"[REDACTED:]","b":"[REDACTED:]","c":"A\n\"\u001f\\"}"#
    );
}

#[test]
fn json_stream_masks_solidus_escaped_secret() {
    assert_eq!(
        json_streamed(&json_stream_secrets(), &[JSON_STREAM_SOLIDUS_ARGS]),
        r#"{"k":"[REDACTED:]"}"#
    );
}

#[test]
fn json_stream_masks_secret_written_without_json_escapes() {
    let streamed = JSON_STREAM_UNESCAPED_SECRETS.map(|secret| {
        let only_unescaped = secrets(&[("pw", secret)]);
        json_streamed(&only_unescaped, &[&format!(r#"{{"k":"{secret}"}}"#)])
    });

    assert_eq!(streamed, [r#"{"k":"[REDACTED:pw]"}"#; 3]);
}

#[test]
fn json_stream_passes_invalid_escapes_through() {
    assert_eq!(
        json_streamed(&json_stream_secrets(), &[JSON_STREAM_INVALID_ESCAPES]),
        JSON_STREAM_INVALID_ESCAPES_NORMALIZED
    );
}

#[test]
fn json_stream_without_secret_is_normalized_only() {
    let no_secrets = Secrets::default();
    let mut redactor = JsonStreamRedactor::default();

    assert_eq!(redactor.push(&no_secrets, ""), "");
    assert_eq!(redactor.push(&no_secrets, r"\u0041\/"), "A/");
    assert_eq!(
        redactor.push(&no_secrets, r#"\b\f\n\r\t\"\\\/"#),
        r#"\b\f\n\r\t\"\\/"#
    );
    assert_eq!(redactor.finish(&no_secrets), "");
}

#[test]
fn json_stream_split_at_every_char_equals_one_push() {
    let secrets = json_stream_secrets();

    for text in JSON_STREAM_TEXTS {
        let one_push = json_streamed(&secrets, &[text]);
        for split in char_boundaries(text) {
            let (head, tail) = text.split_at(split);
            assert_eq!(
                json_streamed(&secrets, &[head, tail]),
                one_push,
                "{text} split {split}"
            );
        }
        assert_eq!(
            json_streamed(&secrets, &single_chars(text)),
            one_push,
            "{text}"
        );
    }
}

fn char_boundaries(text: &str) -> Vec<usize> {
    text.char_indices()
        .map(|(at, _)| at)
        .chain([text.len()])
        .collect()
}

fn single_chars(text: &str) -> Vec<&str> {
    char_boundaries(text)
        .windows(2)
        .map(|pair| &text[pair[0]..pair[1]])
        .collect()
}

#[test]
fn json_stream_holds_incomplete_escape() {
    let secrets = json_stream_secrets();
    let mut redactor = JsonStreamRedactor::default();

    assert_eq!(redactor.push(&secrets, r#""\uD83D\uDE0"#), "\"");
    assert_eq!(redactor.push(&secrets, r#"0""#), "😀\"");
    assert_eq!(redactor.finish(&secrets), "");
}

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(JSON_STREAM_LCG_MULTIPLIER)
            .wrapping_add(JSON_STREAM_LCG_INCREMENT);
        let high_bits = self.0 >> JSON_STREAM_LCG_WEAK_LOW_BITS;
        usize::try_from(high_bits).expect("the high bits fit usize") % bound
    }

    fn pick<'t>(&mut self, texts: &[&'t str]) -> &'t str {
        texts[self.below(texts.len())]
    }
}

fn unicode_escaped(character: char, uppercase: bool) -> String {
    character
        .encode_utf16(&mut [0; 2])
        .iter()
        .map(|unit| {
            if uppercase {
                format!("\\u{unit:04X}")
            } else {
                format!("\\u{unit:04x}")
            }
        })
        .collect()
}

fn written_by_model(secret: &str, random: &mut Lcg) -> String {
    if random.below(JSON_STREAM_UNESCAPED_ONE_IN) == 0 {
        return secret.to_owned();
    }
    secret
        .chars()
        .map(|character| match (random.below(5), character) {
            (0, _) => unicode_escaped(character, true),
            (1, _) => unicode_escaped(character, false),
            (2, '/') => r"\/".to_owned(),
            (3, _) => character.to_string(),
            _ => json_escaped(character),
        })
        .collect()
}

fn json_escaped(character: char) -> String {
    let quoted = canonical::string(character.encode_utf8(&mut [0; 4]));
    let quoted = quoted.as_str();
    quoted[1..quoted.len() - 1].to_owned()
}

fn json_stream_filler(random: &mut Lcg) -> String {
    (0..random.below(JSON_STREAM_MAX_FILLER_FRAGMENTS + 1))
        .map(|_| random.pick(&JSON_STREAM_FRAGMENTS))
        .collect()
}

fn random_chunks<'t>(text: &'t str, random: &mut Lcg) -> Vec<&'t str> {
    let mut chunks = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let characters = 1 + random.below(JSON_STREAM_MAX_CHUNK_CHARS);
        let end = rest
            .char_indices()
            .nth(characters)
            .map_or(rest.len(), |(at, _)| at);
        let (chunk, later) = rest.split_at(end);
        chunks.push(chunk);
        rest = later;
    }
    chunks
}

#[test]
fn json_stream_generated_inputs_never_leak() {
    let secrets = json_stream_secrets();
    let leaked_forms: Vec<String> = JSON_STREAM_SECRETS
        .iter()
        .flat_map(|secret| {
            let quoted = canonical::string(secret);
            let quoted = quoted.as_str();
            [(*secret).to_owned(), quoted[1..quoted.len() - 1].to_owned()]
        })
        .collect();
    let mut random = Lcg(JSON_STREAM_SEED);

    for case in 0..JSON_STREAM_GENERATED_CASES {
        let secret = random.pick(&JSON_STREAM_SECRETS);
        let mut args = json_stream_filler(&mut random);
        args.push_str(&written_by_model(secret, &mut random));
        args.push_str(&json_stream_filler(&mut random));
        let one_push = json_streamed(&secrets, &[&args]);
        let chunks = random_chunks(&args, &mut random);

        assert_eq!(
            json_streamed(&secrets, &chunks),
            one_push,
            "case {case}: {args} as {chunks:?}"
        );
        for form in &leaked_forms {
            assert!(
                !one_push.contains(form.as_str()),
                "case {case}: {args} leaked as {one_push}"
            );
        }
    }
}

#[test]
fn json_stream_hold_back_bounded() {
    let secrets = json_stream_secrets();
    let longest_secret = JSON_STREAM_SECRETS
        .iter()
        .map(|secret| secret.len())
        .max()
        .expect("the secret list is not empty");
    let args: String = JSON_STREAM_NEAR_MISS
        .chars()
        .cycle()
        .take(JSON_STREAM_LONG_ARGS_BYTES)
        .collect();
    let mut redactor = JsonStreamRedactor::default();
    let mut emitted = String::new();

    for start in (0..args.len()).step_by(JSON_STREAM_PUSH_BYTES) {
        let pushed = args.len().min(start + JSON_STREAM_PUSH_BYTES);
        emitted.push_str(&redactor.push(&secrets, &args[start..pushed]));
        let held = pushed - emitted.len();
        assert!(
            held <= longest_secret + JSON_STREAM_ESCAPE_HOLD_BYTES,
            "{held} bytes held after {pushed}"
        );
    }
    emitted.push_str(&redactor.finish(&secrets));
    assert!(emitted == args, "long args without a secret changed");
}

const HALF_ESCAPED_WRITINGS: [&str; 3] = [r#"p\"w\d-77"#, r#"p"w\\d-77"#, r"p\u0022w\d-77"];
const HALF_ESCAPED_SHOWN_CLEAR: [&str; 4] = [
    JSON_STREAM_ESCAPED,
    r#"p\"w\d-77"#,
    r#"p"w\\d-77"#,
    r"p\u0022w\d-77",
];
const HALF_ESCAPED_PLACEHOLDER: &str = "[REDACTED:escaped]";
const PLACEHOLDER_START: &str = "[REDACTED:";
const STARTS_WITH_BACKSLASH: &str = "\\lead-a1b2";
const ENDS_WITH_BACKSLASH: &str = "trail-c3d4\\";
const ENDS_WITH_TWO_BACKSLASHES: &str = "trail-c3d4\\\\";
const TWO_ADJACENT_BACKSLASHES: &str = "mid\\\\dle-e5f6";
const BACKSLASH_BEFORE_QUOTE: &str = "quo\\\"te-k1l2";
const BACKSLASH_BEFORE_LINE_FEED: &str = "ctl\\\nx-m3n4";
const CONTROL_CHARACTERS: &str = "line-g7\nfeed\u{1f}h8";
const HOLDS_ESCAPED_SOLIDUS: &str = r"sla\/sh-i9j0";
const HOLDS_UNICODE_ESCAPE: &str = r"uni\u0041code-9";
const SHORT_ONCE_UNESCAPED: &str = r"\u0041b\u0043d";
const EVERY_CHOICE_SECRETS: [&str; 6] = [
    JSON_STREAM_ESCAPED,
    STARTS_WITH_BACKSLASH,
    ENDS_WITH_BACKSLASH,
    TWO_ADJACENT_BACKSLASHES,
    CONTROL_CHARACTERS,
    HOLDS_ESCAPED_SOLIDUS,
];
const RUNS_OUTSIDE_THE_BOUNDS: [&str; 10] = [
    r"mid\dle-e5f6 ",
    r"mid\\\\\dle-e5f6 ",
    r"mid\\\\\\\\\dle-e5f6 ",
    r#"quo"te-k1l2 "#,
    r#"quo\\\\"te-k1l2 "#,
    "ctl\nx-m3n4 ",
    "ctl\\\\\\\nx-m3n4 ",
    r"ctl\nx-m3n4 ",
    r"ctl\\\\nx-m3n4 ",
    r"trail-c3d4\ ",
];
const NEAR_MISSES: [&str; 5] = [
    r#"{"k":"p\"w\d-7"}"#,
    r#"{"k":"p\"w\x-77"}"#,
    r#"{"k":"q\"w\d-77"}"#,
    r#"{"k":"p"w\\d-7 7"}"#,
    r#"p\"w\d-7"#,
];
const VALID_ARGUMENTS_WITHOUT_A_SECRET: &str =
    r#"{"deep":[1,{"quoted":"a\\b \"q\" \n p\"w"}],"k":"plain words"}"#;
const SHORTER_SECRET: &str = "pre-fix1";
const LONGER_SECRET: &str = "pre-fix1\"\\tail";
const INNER_SECRET: &str = "x1\\tail-9";
const OUTER_SECRET: &str = "wrap\"x1\\tail-9";
const EXTENDED_SECRET: &str = "ch\"ain-12";
const EXTENDING_SECRET: &str = "ch\"ain-12\\tail";
const SSE_MESSAGE: &str = "message";
const HTTP_OK: u16 = 200;
const UNPARSABLE_ARGUMENT_FRAGMENTS: [&str; 5] = [
    r#"{"a":"p\"w"#,
    r#"\d-77","b":"p"#,
    r#""w\\d-77","c":"p\u00"#,
    r"22w\d-7",
    r#"7""#,
];
const UNPARSABLE_ARGUMENTS_REDACTED: &str =
    r#"{"a":"[REDACTED:escaped]","b":"[REDACTED:escaped]","c":"[REDACTED:escaped]""#;
const ENDS_WITH_BACKSLASH_AFTER_QUOTE: &str = r#"pa"ssword\"#;
const SHORT_ONCE_SOLIDUS_UNESCAPED: &str = r#"a"b\/cde"#;
const LOOKS_LIKE_UNICODE_ESCAPE: &str = "u0041secretkey";
const READ_AS_ESCAPE_AFTER_BACKSLASH: [&str; 4] = ["", "/", "u0041", "n"];
const STARTS_WITH_SOLIDUS: &str = "/x-key-12";
const STARTS_WITH_ESCAPE_LETTER: &str = "nl-key-1234";
const UNICODE_ESCAPED_BACKSLASH: &str = r"\u005c";
const BACKSLASHES_ONLY_SECRET: &str = r"\u005c\u005c\u005c\u005c";
const BACKSLASHES_ONLY_SECRET_UNESCAPED: &str = r"\\\\\\\\";
const BACKSLASH_RUN_ESCAPES: std::ops::RangeInclusive<usize> = 6..=30;
const BACKSLASH_RUNS_SHOWN: [(usize, &str); 2] = [
    (9, r"a[REDACTED:slashes]\\b"),
    (13, "a[REDACTED:slashes][REDACTED:slashes]b"),
];

fn half_escaped_secrets() -> Secrets {
    secrets(&[
        ("escaped", JSON_STREAM_ESCAPED),
        ("leading", STARTS_WITH_BACKSLASH),
        ("trailing", ENDS_WITH_BACKSLASH),
        ("adjacent", TWO_ADJACENT_BACKSLASHES),
        ("control", CONTROL_CHARACTERS),
        ("solidus", HOLDS_ESCAPED_SOLIDUS),
    ])
}

fn normalized(json_text: &str) -> String {
    json_streamed(&Secrets::default(), &[json_text])
}

fn plain_or_escaped_writings(secret: &str) -> Vec<String> {
    let mut writings = vec![String::new()];
    for character in secret.chars() {
        let escaped = json_escaped(character);
        let plain = character.to_string();
        let choices = if escaped == plain {
            vec![plain]
        } else {
            vec![plain, escaped]
        };
        writings = writings
            .iter()
            .flat_map(|written| {
                choices
                    .iter()
                    .map(move |choice| format!("{written}{choice}"))
            })
            .collect();
    }
    writings
}

fn journaled_arguments(secrets: &Secrets, arguments: canonical::Canonical) -> String {
    let call = Piece::ToolCall {
        id: "c1".to_owned(),
        name: "echo".to_owned(),
        arguments,
    };
    match redact_parts(secrets, vec![call]).remove(0) {
        Piece::ToolCall { arguments, .. } => arguments.as_str().to_owned(),
        other => panic!("a tool call became {other:?}"),
    }
}

#[test]
fn half_escaped_secret_is_redacted_in_streamed_arguments() {
    let secrets = json_stream_secrets();

    for writing in HALF_ESCAPED_WRITINGS {
        let arguments = format!(r#"{{"k":"{writing}"}}"#);
        assert_eq!(
            json_streamed(&secrets, &[&arguments]),
            format!(r#"{{"k":"{HALF_ESCAPED_PLACEHOLDER}"}}"#),
            "{writing}"
        );
    }
}

#[test]
fn half_escaped_stream_split_at_every_byte_equals_one_push() {
    let one_value = json_stream_secrets();
    let value_extending_another = secrets(&[
        ("extended", EXTENDED_SECRET),
        ("extending", EXTENDING_SECRET),
    ]);

    for writing in HALF_ESCAPED_WRITINGS {
        assert_every_split_equals_one_push(
            &one_value,
            &format!(r#"{{"a":"\\","k":"{writing}\\","z":"p\"w"}}"#),
            &format!(r#"{{"a":"\\","k":"{HALF_ESCAPED_PLACEHOLDER}\\","z":"p\"w"}}"#),
        );
    }
    assert_every_split_equals_one_push(
        &value_extending_another,
        r#"{"k":"ch\"ain-12\tail"}"#,
        r#"{"k":"[REDACTED:extending]"}"#,
    );
    assert_every_split_equals_one_push(
        &value_extending_another,
        r#"{"k":"ch\"ain-12\tai!"}"#,
        r#"{"k":"[REDACTED:]\tai!"}"#,
    );
}

fn assert_every_split_equals_one_push(secrets: &Secrets, arguments: &str, one_push: &str) {
    assert_eq!(json_streamed(secrets, &[arguments]), one_push);
    for split in char_boundaries(arguments) {
        let (head, tail) = arguments.split_at(split);
        assert_eq!(
            json_streamed(secrets, &[head, tail]),
            one_push,
            "{arguments} split {split}"
        );
    }
    assert_eq!(
        json_streamed(secrets, &single_chars(arguments)),
        one_push,
        "{arguments}"
    );
}

#[test]
fn every_plain_or_escaped_choice_per_character_is_redacted() {
    let secrets = half_escaped_secrets();
    let mut random = Lcg(JSON_STREAM_SEED);

    for secret in EVERY_CHOICE_SECRETS {
        for writing in plain_or_escaped_writings(secret) {
            let shown = json_streamed(&secrets, &[&format!(r#"{{"k":"{writing}"}}"#)]);
            assert!(shown.contains(PLACEHOLDER_START), "{writing} shown {shown}");
            assert!(
                !shown.contains(&normalized(&writing)),
                "{writing} shown {shown}"
            );
        }
    }
    for case in 0..JSON_STREAM_GENERATED_CASES {
        let secret = random.pick(&EVERY_CHOICE_SECRETS);
        let mut arguments = json_stream_filler(&mut random);
        arguments.push_str(&written_by_model(secret, &mut random));
        arguments.push_str(&json_stream_filler(&mut random));
        let one_push = json_streamed(&secrets, &[&arguments]);
        let chunks = random_chunks(&arguments, &mut random);

        assert_eq!(
            json_streamed(&secrets, &chunks),
            one_push,
            "case {case}: {arguments} as {chunks:?}"
        );
        for writing in plain_or_escaped_writings(secret) {
            assert!(
                !one_push.contains(&normalized(&writing)),
                "case {case}: {arguments} leaked {writing} as {one_push}"
            );
        }
    }
}

#[test]
fn backslash_runs_outside_the_bounds_stay_clear() {
    let secrets = secrets(&[
        ("adjacent", TWO_ADJACENT_BACKSLASHES),
        ("quote", BACKSLASH_BEFORE_QUOTE),
        ("control", BACKSLASH_BEFORE_LINE_FEED),
        ("trailing", ENDS_WITH_TWO_BACKSLASHES),
    ]);

    for text in RUNS_OUTSIDE_THE_BOUNDS {
        assert_eq!(json_streamed(&secrets, &[text]), text, "{text}");
    }
    assert_eq!(
        json_streamed(&secrets, &[r"trail-c3d4\\\ "]),
        "[REDACTED:trailing] "
    );
    assert_eq!(
        json_streamed(&secrets, &[r"trail-c3d4\\\\\ "]),
        r"[REDACTED:]\ "
    );
}

#[test]
fn arguments_without_a_secret_are_unchanged() {
    let secrets = half_escaped_secrets();

    assert_eq!(
        json_streamed(&secrets, &[JSON_STREAM_INVALID_ESCAPES]),
        JSON_STREAM_INVALID_ESCAPES_NORMALIZED
    );
    for text in NEAR_MISSES
        .into_iter()
        .chain([VALID_ARGUMENTS_WITHOUT_A_SECRET])
    {
        assert_eq!(json_streamed(&secrets, &[text]), text, "{text}");
    }
    for text in NEAR_MISSES.into_iter().chain([JSON_STREAM_INVALID_ESCAPES]) {
        let unparsable = canonical::string(text);
        assert_eq!(
            journaled_arguments(&secrets, unparsable.clone()),
            unparsable.as_str(),
            "{text}"
        );
    }
    let valid: Value = serde_json::from_str(VALID_ARGUMENTS_WITHOUT_A_SECRET).unwrap();
    assert_eq!(
        journaled_arguments(&secrets, canonical::encode(&valid)),
        VALID_ARGUMENTS_WITHOUT_A_SECRET
    );
}

#[test]
fn exact_form_wins_and_keeps_its_placeholder() {
    let secrets = secrets(&[
        ("shorter", SHORTER_SECRET),
        ("longer", LONGER_SECRET),
        ("inner", INNER_SECRET),
        ("outer", OUTER_SECRET),
    ]);

    let shown = [
        r#"pre-fix1"\tail"#,
        r#"pre-fix1\"\\tail"#,
        r#"pre-fix1\"\tail"#,
        r#"pre-fix1"\\tail"#,
        r#"wrap\"x1\tail-9"#,
        r#"pre-fix1\"\tai"#,
    ]
    .map(|written| json_streamed(&secrets, &[&format!(r#"{{"k":"{written}"}}"#)]));

    assert_eq!(
        shown,
        [
            r#"{"k":"[REDACTED:longer]"}"#,
            r#"{"k":"[REDACTED:]"}"#,
            r#"{"k":"[REDACTED:longer]"}"#,
            r#"{"k":"[REDACTED:longer]"}"#,
            r#"{"k":"[REDACTED:outer]"}"#,
            r#"{"k":"[REDACTED:]\"\tai"}"#,
        ]
    );
}

fn openai_call_batches(effect: u64, argument_fragments: &[&str]) -> Vec<Value> {
    let mut chunks: Vec<Value> = argument_fragments
        .iter()
        .map(|fragment| json!({"index": 0, "function": {"arguments": fragment}}))
        .collect();
    chunks[0]["id"] = json!("c1");
    chunks[0]["type"] = json!("function");
    chunks[0]["function"]["name"] = json!("echo");
    let mut deltas: Vec<Value> = chunks
        .into_iter()
        .map(|call| json!({"index": 0, "delta": {"tool_calls": [call]}, "finish_reason": null}))
        .collect();
    deltas.push(json!({"index": 0, "delta": {}, "finish_reason": "tool_calls"}));
    deltas
        .into_iter()
        .map(|choice| {
            let data = json!({"choices": [choice]}).to_string();
            json!({
                "type": "model_stream",
                "effect": effect,
                "events": [{"event": SSE_MESSAGE, "data": data}],
            })
        })
        .collect()
}

fn stream_end(effect: u64) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "stream_end": {"status": HTTP_OK, "headers": {}},
        "now_ms": 0,
        "random": 0,
    })
}

fn streamed_arguments(docs: &[Value]) -> String {
    docs.iter()
        .filter_map(|ok| ok["stream"].as_array())
        .flatten()
        .filter(|item| item["type"] == "tool_call_delta")
        .map(|item| item["arguments"].as_str().unwrap())
        .collect()
}

#[test]
fn unparsable_arguments_are_redacted_in_the_journal() {
    let session = json!({
        "secrets": {"user": {"escaped": JSON_STREAM_ESCAPED}},
        "stream": true,
        "capture_content": true,
    });
    let mut run = Run::new();
    let tools = vec![code_tool("echo", "Echo")];
    let started = send(&mut run, &start(OPENAI_MODEL, tools, session.clone()));
    let effect = model_effect(&started);
    let mut docs: Vec<Value> = openai_call_batches(effect, &UNPARSABLE_ARGUMENT_FRAGMENTS)
        .iter()
        .map(|batch| send(&mut run, batch))
        .collect();
    docs.push(send(&mut run, &stream_end(effect)));
    let ended = &docs[docs.len() - 1];

    for doc in &docs {
        for sink in SINKS.into_iter().chain(["stream"]) {
            for clear in HALF_ESCAPED_SHOWN_CLEAR {
                assert!(!holds(&doc[sink], clear), "{clear:?} in {sink}: {doc}");
            }
        }
    }
    assert_eq!(streamed_arguments(&docs), UNPARSABLE_ARGUMENTS_REDACTED);
    let responded = &ended["events"][0];
    assert_eq!(responded["type"], "model_responded", "{ended}");
    assert_eq!(
        responded["content"][0]["arguments"], UNPARSABLE_ARGUMENTS_REDACTED,
        "{ended}"
    );
    assert_eq!(
        entries(ended)[0]["response"]["content"],
        responded["content"]
    );

    let journal: Vec<String> = [&started]
        .into_iter()
        .chain(&docs)
        .flat_map(entry_texts)
        .collect();
    let resumed = send(
        &mut Run::new(),
        &json!({"type": "resume", "v": 1, "journal": journal, "session": session}),
    );
    assert_eq!(entry_texts(&resumed), Vec::<String>::new(), "{resumed}");
    assert_eq!(resumed["effects"], ended["effects"]);
    assert_eq!(resumed["status"], ended["status"]);
}

fn journaled_unparsable(secrets: &Secrets, arguments: &str) -> String {
    let journaled = journaled_arguments(secrets, canonical::string(arguments));
    serde_json::from_str(&journaled).expect("unparsable arguments are journaled as a string")
}

#[test]
fn secret_matching_only_the_raw_arguments_is_redacted_next_to_another_secret() {
    for (value, written, shown) in [
        (
            ENDS_WITH_BACKSLASH_AFTER_QUOTE,
            r#"pa"ssword\/x"#,
            "[REDACTED:v]/x",
        ),
        (SHORT_ONCE_SOLIDUS_UNESCAPED, r#"a"b\/cde"#, "[REDACTED:v]"),
        (
            LOOKS_LIKE_UNICODE_ESCAPE,
            r"\u0041secretkey",
            r"\[REDACTED:v]",
        ),
    ] {
        let secrets = secrets(&[("v", value), ("other", ESCAPED), ("plain", PLAIN)]);

        assert_eq!(
            journaled_unparsable(&secrets, &format!("{{k:{written},{PLAIN}")),
            format!("{{k:{shown},[REDACTED:plain]"),
            "{written}"
        );
    }
}

#[test]
fn journaled_arguments_keep_the_text_around_a_secret_as_written() {
    let secrets = secrets(&[
        ("escaped", JSON_STREAM_ESCAPED),
        ("trailing", ENDS_WITH_BACKSLASH_AFTER_QUOTE),
        ("solidus", STARTS_WITH_SOLIDUS),
        ("letter", STARTS_WITH_ESCAPE_LETTER),
    ]);

    for (written, shown) in [
        (
            r#"\u0041\/ p\"w\d-77 \u0042 p\u0022w\d-77 \/"#,
            r"\u0041\/ [REDACTED:escaped] \u0042 [REDACTED:escaped] \/",
        ),
        (r"\u0041\u000al-key-1234 \/", r"\u0041[REDACTED:] \/"),
        (r#"\/pa"ssword\/x-key-12 \/"#, r"\/[REDACTED:trailing] \/"),
    ] {
        assert_eq!(journaled_unparsable(&secrets, written), shown, "{written}");
    }
}

#[test]
fn journaled_generated_arguments_never_leak() {
    let secrets = half_escaped_secrets();
    let mut random = Lcg(JSON_STREAM_SEED);

    for case in 0..JSON_STREAM_GENERATED_CASES {
        let plain = random.pick(&EVERY_CHOICE_SECRETS);
        let escaped = random.pick(&EVERY_CHOICE_SECRETS);
        let arguments = [
            json_stream_filler(&mut random),
            plain.to_owned(),
            random.pick(&READ_AS_ESCAPE_AFTER_BACKSLASH).to_owned(),
            json_stream_filler(&mut random),
            written_by_model(escaped, &mut random),
        ]
        .concat();
        let journaled = journaled_unparsable(&secrets, &arguments);

        let plain_core = plain.trim_matches('\\');
        assert!(
            escaped == plain || !journaled.contains(plain_core),
            "case {case}: {arguments} leaked {plain} as {journaled}"
        );
        for writing in plain_or_escaped_writings(escaped) {
            assert!(
                !normalized(&journaled).contains(&normalized(&writing)),
                "case {case}: {arguments} leaked {writing} as {journaled}"
            );
        }
    }
}

#[test]
fn value_holding_its_own_escape_sequence_is_redacted_when_written_unescaped() {
    let secrets = secrets(&[
        ("solidus", HOLDS_ESCAPED_SOLIDUS),
        ("unicode", HOLDS_UNICODE_ESCAPE),
        ("short", SHORT_ONCE_UNESCAPED),
    ]);

    let shown = [
        HOLDS_ESCAPED_SOLIDUS,
        HOLDS_UNICODE_ESCAPE,
        SHORT_ONCE_UNESCAPED,
    ]
    .map(|written| json_streamed(&secrets, &[&format!(r#"{{"k":"{written}"}}"#)]));

    assert_eq!(
        shown,
        [
            r#"{"k":"[REDACTED:solidus]"}"#,
            r#"{"k":"[REDACTED:unicode]"}"#,
            r#"{"k":"AbCd"}"#,
        ]
    );
}

#[test]
fn value_holding_its_own_escape_sequence_for_backslashes_only_is_redacted_in_every_run() {
    let secrets = secrets(&[("slashes", BACKSLASHES_ONLY_SECRET)]);
    let run_between = |escapes: usize| format!("a{}b", UNICODE_ESCAPED_BACKSLASH.repeat(escapes));

    for escapes in BACKSLASH_RUN_ESCAPES {
        let arguments = run_between(escapes);
        let one_push = json_streamed(&secrets, &[&arguments]);

        assert!(
            !one_push.contains(BACKSLASHES_ONLY_SECRET_UNESCAPED),
            "{arguments} shown {one_push}"
        );
        assert_every_split_equals_one_push(&secrets, &arguments, &one_push);
    }
    for (escapes, shown) in BACKSLASH_RUNS_SHOWN {
        assert_eq!(json_streamed(&secrets, &[&run_between(escapes)]), shown);
    }
}

const SECRET_FORMS_VECTORS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../conformance/governance/secret-forms.json"
));
const PLUS_SLASH_VECTOR: &str = "plus_slash";
const BASE64_STANDARD: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64_URL_SAFE: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const BASE64_PAD: char = '=';
const BASE64_CHAR_BITS: usize = 6;
const BASE64_CHAR_MASK: usize = (1 << BASE64_CHAR_BITS) - 1;
const BASE64_GROUP_CHARS: usize = 4;
const BASE64_GROUP_BYTES: usize = 3;
const BYTE_BITS: usize = 8;
const EMBEDDED_MAX_NEIGHBOUR_BYTES: usize = 5;
const SHORTEST_ENCODED_FORM_CHARS: usize = 10;
const FORM_FILLER_BEFORE: &str = "lead ";
const FORM_FILLER_AFTER: &str = " trail";
const CONTROL_SECRET_BYTES: usize = 16;
const CONTROL_CHAR_TWICE_ESCAPED: &str = r"\\u0001";
const RANDOM_SECRETS: usize = 200;
const RANDOM_SECRET_BYTES: usize = 8;
const RANDOM_SECRET_ALPHABET: &[u8] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~!*'()+/=:&";
const PERCENT_ENCODED_EVERYWHERE: char = '@';
const UNRESERVED_PUNCTUATION: &[u8] = b"-._~";
const URI_COMPONENT_PUNCTUATION: &[u8] = b"-_.!~*'()";

struct FormsVector {
    name: String,
    value: String,
    forms: Vec<String>,
}

fn forms_vectors() -> Vec<FormsVector> {
    let document: Value = serde_json::from_str(SECRET_FORMS_VECTORS).unwrap();
    let text = |member: &Value| member.as_str().unwrap().to_owned();
    document
        .as_array()
        .unwrap()
        .iter()
        .map(|vector| FormsVector {
            name: text(&vector["name"]),
            value: text(&vector["value"]),
            forms: vector["forms"]
                .as_array()
                .unwrap()
                .iter()
                .map(text)
                .collect(),
        })
        .collect()
}

fn vector_secrets(vectors: &[FormsVector]) -> Secrets {
    let pairs: Vec<(&str, &str)> = vectors
        .iter()
        .map(|vector| (vector.name.as_str(), vector.value.as_str()))
        .collect();
    secrets(&pairs)
}

fn placeholder(name: &str) -> String {
    format!("[REDACTED:{name}]")
}

fn has_url_safe_twin(form: &str, forms: &[String]) -> bool {
    let twin = form.replace('+', "-").replace('/', "_");
    twin != form && forms.contains(&twin)
}

#[test]
fn secret_forms_vectors_are_redacted() {
    let vectors = forms_vectors();
    let secrets = vector_secrets(&vectors);

    for vector in &vectors {
        for form in &vector.forms {
            assert_eq!(
                redact_text(&secrets, form),
                placeholder(&vector.name),
                "{} form {form}",
                vector.name
            );
        }
    }
    let plus_slash = vectors
        .iter()
        .find(|vector| vector.name == PLUS_SLASH_VECTOR)
        .expect("the vectors hold a value whose base64 text has + or /");
    assert!(
        plus_slash
            .forms
            .iter()
            .any(|form| has_url_safe_twin(form, &plus_slash.forms))
    );
}

fn base64_text(bytes: &[u8], alphabet: &[u8; 64]) -> String {
    let mut text = String::new();
    let mut bits = 0;
    let mut unwritten_bits = 0;
    for &byte in bytes {
        bits = (bits << BYTE_BITS | usize::from(byte)) & usize::from(u16::MAX);
        unwritten_bits += BYTE_BITS;
        while unwritten_bits >= BASE64_CHAR_BITS {
            unwritten_bits -= BASE64_CHAR_BITS;
            text.push(char::from(
                alphabet[bits >> unwritten_bits & BASE64_CHAR_MASK],
            ));
        }
    }
    if unwritten_bits > 0 {
        let zero_filled = bits << (BASE64_CHAR_BITS - unwritten_bits);
        text.push(char::from(alphabet[zero_filled & BASE64_CHAR_MASK]));
    }
    while !text.len().is_multiple_of(BASE64_GROUP_CHARS) {
        text.push(BASE64_PAD);
    }
    text
}

fn chars_of_embedded_value(bytes_before: usize, value_bytes: usize) -> std::ops::Range<usize> {
    (BYTE_BITS * bytes_before).div_ceil(BASE64_CHAR_BITS)
        ..BYTE_BITS * (bytes_before + value_bytes) / BASE64_CHAR_BITS
}

fn random_bytes(random: &mut Lcg, len: usize) -> Vec<u8> {
    (0..len)
        .map(|_| u8::try_from(random.below(1 << BYTE_BITS)).expect("a value below 256 is a byte"))
        .collect()
}

#[test]
fn embedded_base64_is_redacted_at_every_offset() {
    let vectors = forms_vectors();
    let secrets = vector_secrets(&vectors);
    let mut random = Lcg(JSON_STREAM_SEED);

    for vector in &vectors {
        let value = vector.value.as_bytes();
        for bytes_before in 0..=EMBEDDED_MAX_NEIGHBOUR_BYTES {
            for bytes_after in 0..=EMBEDDED_MAX_NEIGHBOUR_BYTES {
                let mut document = random_bytes(&mut random, bytes_before);
                document.extend_from_slice(value);
                document.extend(random_bytes(&mut random, bytes_after));
                let of_value = chars_of_embedded_value(bytes_before, value.len());
                for alphabet in [BASE64_STANDARD, BASE64_URL_SAFE] {
                    let encoded = base64_text(&document, alphabet);
                    let redacted = redact_text(&secrets, &encoded);
                    let left = encoded[of_value.clone()]
                        .as_bytes()
                        .windows(SHORTEST_ENCODED_FORM_CHARS)
                        .map(|run| str::from_utf8(run).expect("base64 text is ASCII"))
                        .find(|run| redacted.contains(run));
                    assert_eq!(
                        left, None,
                        "{} behind {bytes_before} and before {bytes_after} bytes: {encoded} left as {redacted}",
                        vector.name
                    );
                }
            }
        }
    }
}

#[test]
fn stream_split_at_every_byte_of_every_form_equals_whole() {
    let vectors = forms_vectors();
    let secrets = vector_secrets(&vectors);

    for vector in &vectors {
        let redacted = format!(
            "{FORM_FILLER_BEFORE}{}{FORM_FILLER_AFTER}",
            placeholder(&vector.name)
        );
        for form in &vector.forms {
            let whole = format!("{FORM_FILLER_BEFORE}{form}{FORM_FILLER_AFTER}");
            assert_eq!(redact_text(&secrets, &whole), redacted, "{whole}");
            for split in char_boundaries(&whole) {
                let (head, tail) = whole.split_at(split);
                assert_eq!(
                    streamed(&secrets, &[head, tail]),
                    redacted,
                    "{whole} split {split}"
                );
            }
            assert_eq!(
                streamed(&secrets, &single_chars(&whole)),
                redacted,
                "{whole}"
            );
        }
    }
}

#[test]
fn json_stream_split_at_every_char_of_every_form_leaves_no_form() {
    let vectors = forms_vectors();
    let secrets = vector_secrets(&vectors);
    let redacted = format!(r#"{{"k":"{}"}}"#, placeholder(""));

    for form in vectors.iter().flat_map(|vector| &vector.forms) {
        let args = format!(r#"{{"k":{}}}"#, canonical::string(form).as_str());
        assert_eq!(json_streamed(&secrets, &[&args]), redacted, "{args}");
        for split in char_boundaries(&args) {
            let (head, tail) = args.split_at(split);
            assert_eq!(
                json_streamed(&secrets, &[head, tail]),
                redacted,
                "{args} split {split}"
            );
        }
        assert_eq!(
            json_streamed(&secrets, &single_chars(&args)),
            redacted,
            "{args}"
        );
    }
}

#[test]
fn json_stream_hold_back_covers_the_longest_form() {
    let secret = "\u{1}".repeat(CONTROL_SECRET_BYTES);
    let secrets = secrets(&[("control", secret.as_str())]);
    let longest_form = CONTROL_CHAR_TWICE_ESCAPED.repeat(CONTROL_SECRET_BYTES);
    let (all_but_last, last) = longest_form.split_at(longest_form.len() - 1);
    let mut redactor = JsonStreamRedactor::default();

    assert_eq!(redactor.push(&secrets, all_but_last), "");
    assert_eq!(redactor.push(&secrets, last), placeholder(""));
    assert_eq!(redactor.finish(&secrets), "");

    let args: String = format!("{all_but_last}x")
        .chars()
        .cycle()
        .take(JSON_STREAM_LONG_ARGS_BYTES)
        .collect();
    let mut redactor = JsonStreamRedactor::default();
    let mut emitted = String::new();

    for start in (0..args.len()).step_by(JSON_STREAM_PUSH_BYTES) {
        let pushed = args.len().min(start + JSON_STREAM_PUSH_BYTES);
        emitted.push_str(&redactor.push(&secrets, &args[start..pushed]));
        let held = pushed - emitted.len();
        assert!(
            held <= all_but_last.len() + JSON_STREAM_ESCAPE_HOLD_BYTES,
            "{held} bytes held after {pushed}"
        );
    }
    emitted.push_str(&redactor.finish(&secrets));
    assert!(emitted == args, "long args without a secret changed");
}

fn random_secret(random: &mut Lcg) -> String {
    let percent_encoded_at = random.below(RANDOM_SECRET_BYTES);
    (0..RANDOM_SECRET_BYTES)
        .map(|index| {
            if index == percent_encoded_at {
                PERCENT_ENCODED_EVERYWHERE
            } else {
                char::from(RANDOM_SECRET_ALPHABET[random.below(RANDOM_SECRET_ALPHABET.len())])
            }
        })
        .collect()
}

fn percent_text(bytes: &[u8], kept_punctuation: &[u8]) -> String {
    bytes
        .iter()
        .map(|&byte| {
            if byte.is_ascii_alphanumeric() || kept_punctuation.contains(&byte) {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

fn encoded_forms(value: &str) -> Vec<String> {
    let bytes = value.as_bytes();
    let mut forms = vec![
        bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
        bytes.iter().map(|byte| format!("{byte:02X}")).collect(),
        percent_text(bytes, UNRESERVED_PUNCTUATION),
        percent_text(bytes, URI_COMPONENT_PUNCTUATION),
    ];
    for bytes_before in 0..BASE64_GROUP_BYTES {
        let document = [&vec![0; bytes_before], bytes].concat();
        let of_value = chars_of_embedded_value(bytes_before, bytes.len());
        for alphabet in [BASE64_STANDARD, BASE64_URL_SAFE] {
            forms.push(base64_text(&document, alphabet)[of_value.clone()].to_owned());
        }
    }
    forms
}

#[test]
fn encoded_forms_keep_ten_chars() {
    let mut random = Lcg(JSON_STREAM_SEED);

    for _ in 0..RANDOM_SECRETS {
        let value = random_secret(&mut random);
        let secrets = secrets(&[("random", value.as_str())]);
        for form in encoded_forms(&value) {
            assert_eq!(
                redact_text(&secrets, &form),
                placeholder("random"),
                "{value} as {form}"
            );
            let one_char_short = form
                .as_bytes()
                .windows(SHORTEST_ENCODED_FORM_CHARS - 1)
                .map(|run| str::from_utf8(run).expect("an encoded form is ASCII"));
            for run in one_char_short {
                assert_eq!(redact_text(&secrets, run), run, "{value} as {form}");
            }
        }
    }
}

#[test]
fn two_secrets_with_one_encoded_form_use_the_first_name() {
    let twice_registered = secrets(&[("b-name", "same-value"), ("a-name", "same-value")]);

    assert_eq!(
        redact_text(&twice_registered, "73616d652d76616c7565 c2FtZS12YWx1ZQ=="),
        "[REDACTED:a-name] [REDACTED:a-name]"
    );
}

#[test]
fn secret_list_without_a_value_redacts_nothing() {
    for without_value in [secrets(&[]), secrets(&[("empty", "")])] {
        assert!(without_value.is_empty());
        assert_eq!(redact_text(&without_value, "plain text"), "plain text");
    }
}

#[test]
fn pointers_incl_wildcard() {
    let no_secrets = Secrets::default();
    let marks = pointers(&[
        "/ssn",
        "/cards/*/number",
        "/a~1b",
        "/m~0n",
        "/missing/deeper",
        "/cards/7/number",
        "/count",
        "/nested",
        "/nested/x/0",
    ]);
    let output = json!({
        "ssn": "123-45-6789",
        "cards": [{"number": "4111", "exp": "12/30"}, {"number": 4242}],
        "a/b": true,
        "m~n": null,
        "count": 7,
        "nested": {"x": [1]},
        "keep": "visible",
    });

    assert_eq!(
        redact_output(&output, &marks, &no_secrets),
        Ok(json!({
            "ssn": "[REDACTED:/ssn]",
            "cards": [
                {"number": "[REDACTED:/cards/*/number]", "exp": "12/30"},
                {"number": "[REDACTED:/cards/*/number]"},
            ],
            "a/b": "[REDACTED:/a~1b]",
            "m~n": "[REDACTED:/m~0n]",
            "count": "[REDACTED:/count]",
            "nested": "[REDACTED:/nested]",
            "keep": "visible",
        }))
    );
    assert_eq!(
        redact_output(
            &json!(r#"{"ssn": "123-45-6789", "keep": 1}"#),
            &pointers(&["/ssn"]),
            &no_secrets
        ),
        Ok(json!(r#"{"keep":1,"ssn":"[REDACTED:/ssn]"}"#))
    );
    let failing: [(Value, &str); 5] = [
        (json!("123-45-6789 is not JSON"), "/ssn"),
        (json!({"cards": "flat"}), "/cards/*/number"),
        (json!({"cards": [1]}), "/cards/*/number"),
        (json!([{"ssn": "123-45-6789"}]), "/ssn"),
        (json!({"cards": null}), "/cards/0"),
    ];
    for (output, mark) in failing {
        let error = redact_output(&output, &pointers(&[mark]), &no_secrets)
            .expect_err(&format!("{mark} applied to {output}"));
        assert_eq!(error.pointer.to_string(), mark);
    }
    for malformed in ["ssn", "/a~2", "/a~"] {
        assert_eq!(Pointer::parse(malformed), None, "{malformed}");
    }
}
