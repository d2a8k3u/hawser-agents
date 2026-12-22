use hawser_agents_core::Run;
use serde_json::{Value, json};

const PROVIDER_FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../conformance/providers/provider/"
);
const OPENAI_MODEL: &str = "gpt-5.5";
const ANTHROPIC_MODEL: &str = "claude-haiku-4-5";

fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{PROVIDER_FIXTURES}{name}"))
        .unwrap_or_else(|error| panic!("fixture {name}: {error}"))
}

fn weather_tool() -> Value {
    json!({
        "name": "get_weather",
        "description": "Weather",
        "parameters": {
            "type": "object",
            "properties": {"city": {"type": "string"}, "unit": {"type": "string"}},
            "required": ["city"],
        },
    })
}

fn start_doc(model: &str, tools: Vec<Value>, runtime: Value) -> Value {
    json!({
        "type": "start",
        "run_id": "r1",
        "agent": {
            "name": "a",
            "model": model,
            "instructions": "be brief",
            "tools": tools,
            "runtime": runtime,
        },
        "input": "hi",
    })
}

fn handle(run: &mut Run, input: &Value) -> Value {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    serde_json::from_str(&doc).unwrap()
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc = handle(run, input);
    doc.get("ok")
        .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
        .clone()
}

fn error_kind(run: &mut Run, input: &Value) -> String {
    let doc = handle(run, input);
    doc["error"]["kind"]
        .as_str()
        .unwrap_or_else(|| panic!("input {input} accepted: {doc}"))
        .to_owned()
}

fn entries(ok: &Value) -> Vec<Value> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| serde_json::from_str(entry.as_str().unwrap()).unwrap())
        .collect()
}

fn entry_texts(ok: &Value) -> Vec<String> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn types(ok: &Value) -> Vec<String> {
    entries(ok)
        .iter()
        .map(|entry| entry["type"].as_str().unwrap().to_owned())
        .collect()
}

fn effects(ok: &Value) -> &Vec<Value> {
    ok["effects"].as_array().unwrap()
}

fn model_call(ok: &Value) -> &Value {
    let [effect] = effects(ok).as_slice() else {
        panic!("expected one effect, got {ok}");
    };
    assert_eq!(effect["type"], "model_call");
    effect
}

fn request(ok: &Value) -> Value {
    serde_json::from_str(model_call(ok)["request"].as_str().unwrap()).unwrap()
}

fn seq(effect: &Value) -> u64 {
    effect["seq"].as_u64().unwrap()
}

const HALF_RANDOM: u32 = 1 << 31;
const OVERLOADED_BODY: &str = r#"{"error":{"message":"overloaded"}}"#;

fn http(effect: u64, status: u16, body: &str) -> Value {
    http_with_random(effect, status, body, 0)
}

fn http_with_random(effect: u64, status: u16, body: &str, random: u32) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "http": {"status": status, "headers": {}, "body": body},
        "now_ms": 0,
        "random": random,
    })
}

fn response(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Value {
    json!({"type": "tool_call", "id": id, "name": name, "arguments": arguments})
}

fn tool_output(effect: u64, output: Value) -> Value {
    json!({"type": "tool_result", "effect": effect, "output": output})
}

fn tool_call_effect(ok: &Value) -> u64 {
    let [effect] = effects(ok).as_slice() else {
        panic!("expected one effect, got {ok}");
    };
    assert_eq!(effect["type"], "tool_call");
    seq(effect)
}

fn last_entry(ok: &Value) -> Value {
    entries(ok).pop().unwrap()
}

#[test]
fn start_emits_provider_model_call() {
    let mut run = Run::new();
    let openai = send(
        &mut run,
        &start_doc(
            OPENAI_MODEL,
            vec![weather_tool()],
            json!({"fallback": [ANTHROPIC_MODEL]}),
        ),
    );

    let effect = model_call(&openai);
    assert_eq!(effect["attempt"], 0);
    assert!(effect.get("delay_ms").is_none());
    assert_eq!(
        effect["http"],
        json!({"headers": {"content-type": "application/json"}, "path": "/chat/completions"})
    );
    assert_eq!(effect["model"], OPENAI_MODEL);
    assert_eq!(effect["provider"], "openai");
    assert_eq!(
        request(&openai),
        json!({
            "max_completion_tokens": 8192,
            "messages": [
                {"content": "be brief", "role": "system"},
                {"content": "hi", "role": "user"},
            ],
            "model": OPENAI_MODEL,
            "reasoning_effort": "none",
            "tools": [{"function": {
                "description": "Weather",
                "name": "get_weather",
                "parameters": weather_tool()["parameters"],
            }, "type": "function"}],
        })
    );
    assert_eq!(
        entry_texts(&openai)[1],
        r#"{"attempt":0,"model":"gpt-5.5","seq":1,"type":"model_called","v":0}"#
    );
    assert_eq!(openai["providers"], json!(["openai", "anthropic"]));
    assert_eq!(
        openai["events"],
        json!([
            {"seq": 0, "type": "run_started"},
            {"attempt": 0, "model": OPENAI_MODEL, "provider": "openai", "seq": 1, "type": "model_called"},
        ])
    );
    assert_eq!(
        openai["result"],
        json!({"usage": {"input_tokens": 0, "output_tokens": 0}})
    );
    assert_eq!(openai["status"], "running");

    let anthropic = send(
        &mut Run::new(),
        &start_doc(ANTHROPIC_MODEL, vec![], json!({})),
    );
    let effect = model_call(&anthropic);
    assert_eq!(
        effect["http"],
        json!({
            "headers": {"anthropic-version": "2026-10-21", "content-type": "application/json"},
            "path": "/v1/messages",
        })
    );
    assert_eq!(effect["provider"], "anthropic");
    assert_eq!(
        request(&anthropic),
        json!({
            "max_tokens": 8192,
            "messages": [{"content": [{"text": "hi", "type": "text"}], "role": "user"}],
            "model": ANTHROPIC_MODEL,
            "system": "be brief",
        })
    );
    assert_eq!(anthropic["providers"], json!(["anthropic"]));
}

#[test]
fn http_reply_dispatches_tools_and_journals_decoded_response() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(OPENAI_MODEL, vec![weather_tool()], json!({})),
    );
    let body = fixture("openai-tool-calls.json");

    let ok = send(&mut run, &http(seq(model_call(&started)), 200, &body));

    assert_eq!(
        types(&ok),
        ["model_responded", "tool_called", "tool_called"]
    );
    assert_eq!(
        entries(&ok)[0]["response"],
        json!({
            "content": [
                {"arguments": {"city": "Oslo", "unit": "celsius"}, "id": "call_3kVq9TzW1mP0aXc7Lb2Ny5Rd", "name": "get_weather", "type": "tool_call"},
                {"arguments": {"city": "Rome", "unit": "celsius"}, "id": "call_8hJr4QsE6nY2cFu1Gk0Mw7Tb", "name": "get_weather", "type": "tool_call"},
            ],
            "stop": "end",
            "usage": {"input_tokens": 82, "output_tokens": 54},
        })
    );
    for text in entry_texts(&ok) {
        assert!(!text.contains("chatcmpl"), "raw body journaled: {text}");
    }
    let calls: Vec<&Value> = effects(&ok).iter().collect();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|call| call["type"] == "tool_call" && call["tool"] == "get_weather")
    );
    assert_eq!(
        ok["events"][0],
        json!({"effect": 1, "seq": 2, "stop": "end", "type": "model_responded", "usage": {"input_tokens": 82, "output_tokens": 54}})
    );
    assert_eq!(
        ok["result"],
        json!({"usage": {"input_tokens": 82, "output_tokens": 54}})
    );
    assert!(ok.get("providers").is_none());
}

#[test]
fn failures_retry_fallback_then_halt() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(
            OPENAI_MODEL,
            vec![],
            json!({"fallback": [ANTHROPIC_MODEL], "retry": {"base_ms": 500, "cap_ms": 30000, "max_retries": 3}}),
        ),
    );
    let mut effect = seq(model_call(&started));
    let mut calls = Vec::new();
    for _ in 0..7 {
        let ok = send(
            &mut run,
            &http_with_random(effect, 503, OVERLOADED_BODY, HALF_RANDOM),
        );
        assert_eq!(types(&ok), ["model_failed", "model_called"]);
        let call = model_call(&ok).clone();
        effect = seq(&call);
        calls.push((
            call["model"].clone(),
            call["attempt"].clone(),
            call.get("delay_ms").cloned(),
        ));
    }
    let ok = send(
        &mut run,
        &http_with_random(effect, 503, OVERLOADED_BODY, HALF_RANDOM),
    );

    let some = |delay: u64| Some(json!(delay));
    assert_eq!(
        calls,
        [
            (json!(OPENAI_MODEL), json!(1), some(250)),
            (json!(OPENAI_MODEL), json!(2), some(500)),
            (json!(OPENAI_MODEL), json!(3), some(1000)),
            (json!(ANTHROPIC_MODEL), json!(0), None),
            (json!(ANTHROPIC_MODEL), json!(1), some(250)),
            (json!(ANTHROPIC_MODEL), json!(2), some(500)),
            (json!(ANTHROPIC_MODEL), json!(3), some(1000)),
        ]
    );
    assert_eq!(
        entry_texts(&ok),
        [
            r#"{"class":"overloaded","effect":15,"random":2147483648,"seq":16,"status":503,"type":"model_failed","v":0}"#,
            r#"{"reason":"models_exhausted","seq":17,"type":"run_suspended","v":0}"#,
        ]
    );
    assert!(effects(&ok).is_empty());
    assert_eq!(ok["status"], "suspended");
    assert_eq!(ok["result"]["reason"], "models_exhausted");
    assert_eq!(
        ok["result"]["failure"],
        json!({"status": 503, "text": "overloaded"})
    );
    assert_eq!(
        ok["events"][0],
        json!({"class": "overloaded", "effect": 15, "seq": 16, "status": 503, "type": "model_failed"})
    );
}

const AUTHENTICATION_MESSAGE: &str = "invalid x-api-key";
const SECRET_17: &str = "zq-canary-0123456";

fn rejected_run() -> (Value, Value) {
    let mut run = Run::new();
    let started = send(&mut run, &start_doc(ANTHROPIC_MODEL, vec![], json!({})));
    let failed = send(
        &mut run,
        &http(
            seq(model_call(&started)),
            401,
            &fixture("anthropic-error-authentication.json"),
        ),
    );
    (started, failed)
}

fn failure_text_with_secrets(secrets: Value, message: &str) -> Value {
    let mut start = start_doc(OPENAI_MODEL, vec![], json!({}));
    start["v"] = json!(1);
    start["tenant"] = json!("acme");
    start["session"] = json!({"secrets": {"user": secrets}});
    let mut run = Run::new();
    let started = send(&mut run, &start);
    let body = json!({"error": {"message": message, "code": "insufficient_quota"}});
    let failed = send(
        &mut run,
        &http(seq(model_call(&started)), 402, &body.to_string()),
    );
    assert_eq!(failed["status"], "suspended");
    failed["result"]["failure"]["text"].clone()
}

#[test]
fn rejected_run_reports_provider_failure() {
    let (_, failed) = rejected_run();

    assert_eq!(failed["status"], "suspended");
    assert_eq!(failed["result"]["reason"], "provider_rejected");
    assert_eq!(
        failed["result"]["failure"],
        json!({"code": "authentication_error", "status": 401, "text": AUTHENTICATION_MESSAGE})
    );
    assert_eq!(types(&failed), ["model_failed", "run_suspended"]);
    assert!(
        !entry_texts(&failed)
            .concat()
            .contains(AUTHENTICATION_MESSAGE)
    );
    assert!(
        !failed["events"]
            .to_string()
            .contains(AUTHENTICATION_MESSAGE)
    );
}

#[test]
fn replayed_failure_has_status_and_code_only() {
    let (started, failed) = rejected_run();
    let journal: Vec<String> = [started, failed].iter().flat_map(entry_texts).collect();

    let resumed = send(
        &mut Run::new(),
        &json!({"type": "resume", "journal": journal}),
    );

    assert_eq!(resumed["status"], "suspended");
    assert_eq!(
        resumed["result"]["failure"],
        json!({"code": "authentication_error", "status": 401})
    );
}

#[test]
fn failure_text_secret_redacted() {
    let secret = "billing-secret-01";
    let text = failure_text_with_secrets(
        json!({"billing": secret}),
        &format!("Insufficient balance: {secret}\nretry"),
    );

    assert_eq!(text, "Insufficient balance: [REDACTED:billing] retry");
}

#[test]
fn secret_across_cap_is_redacted_before_cap() {
    let padding = "a".repeat(505);
    let text = failure_text_with_secrets(
        json!({"key": SECRET_17}),
        &format!("{padding}{SECRET_17}tail"),
    );

    assert_eq!(text, format!("{padding}[RED..."));
    assert!(!text.as_str().unwrap().contains(&SECRET_17[..4]));
}

#[test]
fn secret_with_tab_or_accent_is_redacted_before_mapping() {
    let text = failure_text_with_secrets(
        json!({"tabbed": "tab\tsecret-01", "accented": "caf\u{e9}-secret-01"}),
        "tab\tsecret-01 and caf\u{e9}-secret-01",
    );

    assert_eq!(text, "[REDACTED:tabbed] and [REDACTED:accented]");
}

#[test]
fn retried_then_completed_run_has_no_failure() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(OPENAI_MODEL, vec![], json!({"retry": {"max_retries": 1}})),
    );
    let retry = send(
        &mut run,
        &http(seq(model_call(&started)), 503, OVERLOADED_BODY),
    );
    let completed = send(
        &mut run,
        &response(
            seq(model_call(&retry)),
            json!([{"type": "text", "text": "done"}]),
        ),
    );

    assert_eq!(completed["status"], "completed");
    assert!(completed["result"].get("failure").is_none());
}

#[test]
fn failure_report_stays_small() {
    let mut run = Run::new();
    let started = send(&mut run, &start_doc(ANTHROPIC_MODEL, vec![], json!({})));
    let body = json!({"type": "error", "error": {"type": "authentication_error", "message": "m".repeat(1024 * 1024)}});
    let failed = send(
        &mut run,
        &http(seq(model_call(&started)), 401, &body.to_string()),
    );

    let failure = &failed["result"]["failure"];
    assert_eq!(failure["text"].as_str().map(str::len), Some(512));
    assert!(failure.to_string().len() <= 600, "{failure}");
}

#[test]
fn next_turn_keeps_chain_position_and_resets_retries() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(
            OPENAI_MODEL,
            vec![weather_tool()],
            json!({"fallback": [ANTHROPIC_MODEL], "retry": {"max_retries": 1}}),
        ),
    );
    let mut effect = seq(model_call(&started));
    for _ in 0..3 {
        let failed = send(&mut run, &http(effect, 503, OVERLOADED_BODY));
        effect = seq(model_call(&failed));
    }
    let dispatched = send(&mut run, &weather_reply(effect));

    let next_turn = send(
        &mut run,
        &tool_output(tool_call_effect(&dispatched), json!("sunny")),
    );

    assert_eq!(
        last_entry(&next_turn),
        json!({"attempt": 0, "model": ANTHROPIC_MODEL, "seq": 11, "type": "model_called", "v": 0})
    );
    assert_eq!(model_call(&next_turn)["provider"], "anthropic");
}

fn halted_run() -> (Run, Value) {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(
            OPENAI_MODEL,
            vec![],
            json!({"fallback": [ANTHROPIC_MODEL], "retry": {"max_retries": 0}}),
        ),
    );
    let fallback = send(
        &mut run,
        &http(seq(model_call(&started)), 503, OVERLOADED_BODY),
    );
    let halted = send(
        &mut run,
        &http(seq(model_call(&fallback)), 503, OVERLOADED_BODY),
    );
    (run, halted)
}

#[test]
fn continue_restarts_chain_head_only_when_halted() {
    let mut running = Run::new();
    send(
        &mut running,
        &start_doc(OPENAI_MODEL, vec![], json!({"fallback": [ANTHROPIC_MODEL]})),
    );
    assert_eq!(
        error_kind(&mut running, &json!({"type": "continue"})),
        "unexpected_input"
    );

    let (mut run, halted) = halted_run();
    assert_eq!(halted["status"], "suspended");

    let ok = send(&mut run, &json!({"type": "continue"}));

    assert_eq!(
        entry_texts(&ok),
        [
            r#"{"seq":6,"type":"run_continued","v":0}"#,
            r#"{"attempt":0,"model":"gpt-5.5","seq":7,"type":"model_called","v":0}"#,
        ]
    );
    assert_eq!(model_call(&ok)["provider"], "openai");
    assert_eq!(ok["status"], "running");
    assert_eq!(
        error_kind(&mut run, &json!({"type": "continue"})),
        "unexpected_input"
    );
}

#[test]
fn truncated_reply_stops_without_dispatch() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(ANTHROPIC_MODEL, vec![weather_tool()], json!({})),
    );
    let body = json!({
        "content": [{"type": "tool_use", "id": "toolu_1", "name": "get_weather", "input": {"city": "Os"}}],
        "stop_reason": "max_tokens",
        "usage": {"input_tokens": 10, "output_tokens": 20},
    })
    .to_string();

    let ok = send(&mut run, &http(seq(model_call(&started)), 200, &body));

    assert_eq!(types(&ok), ["model_responded", "run_stopped"]);
    assert_eq!(
        entry_texts(&ok)[1],
        r#"{"reason":"output_truncated","seq":3,"type":"run_stopped","v":0}"#
    );
    assert!(effects(&ok).is_empty());
    assert_eq!(ok["status"], "stopped");
    assert_eq!(ok["result"]["reason"], "output_truncated");
}

#[test]
fn refusal_falls_back_window_exceeded_retries() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(ANTHROPIC_MODEL, vec![], json!({"fallback": [OPENAI_MODEL]})),
    );

    let retried = send(
        &mut run,
        &http_with_random(
            seq(model_call(&started)),
            200,
            &fixture("anthropic-window-exceeded.json"),
            HALF_RANDOM,
        ),
    );
    let window_failure = &entries(&retried)[0];
    assert_eq!(window_failure["class"], "context_overflow");
    assert_eq!(
        window_failure["usage"],
        json!({"input_tokens": 199000, "output_tokens": 1000})
    );
    let retry = model_call(&retried);
    assert_eq!(
        (&retry["model"], &retry["attempt"], &retry["delay_ms"]),
        (&json!(ANTHROPIC_MODEL), &json!(1), &json!(250))
    );

    let fallback = send(
        &mut run,
        &http(seq(retry), 200, &fixture("anthropic-refusal.json")),
    );
    let refusal = &entries(&fallback)[0];
    assert_eq!(
        (&refusal["class"], &refusal["code"]),
        (&json!("refused"), &json!("cyber"))
    );
    let call = model_call(&fallback);
    assert_eq!(
        (&call["model"], &call["attempt"], call.get("delay_ms")),
        (&json!(OPENAI_MODEL), &json!(0), None)
    );
    assert_eq!(
        fallback["result"]["usage"],
        json!({"input_tokens": 199412, "output_tokens": 1000})
    );
}

fn weather_reply(effect: u64) -> Value {
    json!({
        "type": "model_result",
        "effect": effect,
        "response": {
            "content": [tool_call("c1", "get_weather", json!({"city": "Oslo"}))],
            "usage": {"input_tokens": 10, "output_tokens": 5},
        },
    })
}

fn assert_stopped_before_model_call(ok: &Value, reason: &str) {
    let stop = last_entry(ok);
    assert_eq!(
        (&stop["type"], &stop["reason"]),
        (&json!("run_stopped"), &json!(reason)),
        "{ok}"
    );
    assert!(!types(ok).contains(&"model_called".to_owned()), "{ok}");
    assert!(effects(ok).is_empty());
    assert_eq!(ok["status"], "stopped");
}

#[test]
fn budgets_stop_before_model_called() {
    let mut steps = Run::new();
    let started = send(
        &mut steps,
        &start_doc(
            OPENAI_MODEL,
            vec![weather_tool()],
            json!({"budgets": {"steps": 1}}),
        ),
    );
    let dispatched = send(&mut steps, &weather_reply(seq(model_call(&started))));
    let ok = send(
        &mut steps,
        &tool_output(tool_call_effect(&dispatched), json!("sunny")),
    );
    assert_stopped_before_model_call(&ok, "budget_steps");

    let mut calls = Run::new();
    let started = send(
        &mut calls,
        &start_doc(OPENAI_MODEL, vec![], json!({"budgets": {"model_calls": 1}})),
    );
    let ok = send(
        &mut calls,
        &http(seq(model_call(&started)), 503, OVERLOADED_BODY),
    );
    assert_eq!(types(&ok), ["model_failed", "run_stopped"]);
    assert_stopped_before_model_call(&ok, "budget_model_calls");

    let mut tokens = Run::new();
    let started = send(
        &mut tokens,
        &start_doc(
            ANTHROPIC_MODEL,
            vec![],
            json!({"budgets": {"tokens": 200000}}),
        ),
    );
    let ok = send(
        &mut tokens,
        &http(
            seq(model_call(&started)),
            200,
            &fixture("anthropic-window-exceeded.json"),
        ),
    );
    assert_eq!(types(&ok), ["model_failed", "run_stopped"]);
    assert_stopped_before_model_call(&ok, "budget_tokens");
}

#[test]
fn tool_cap_stops_with_zero_dispatch() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(
            OPENAI_MODEL,
            vec![weather_tool()],
            json!({"budgets": {"tool_calls_per_tool": 1}}),
        ),
    );

    let ok = send(
        &mut run,
        &http(
            seq(model_call(&started)),
            200,
            &fixture("openai-tool-calls.json"),
        ),
    );

    assert_eq!(types(&ok), ["model_responded", "run_stopped"]);
    assert_eq!(
        entry_texts(&ok)[1],
        r#"{"reason":"budget_tool_calls","seq":3,"tool":"get_weather","type":"run_stopped","v":0}"#
    );
    assert!(effects(&ok).is_empty());
    assert_eq!(ok["result"]["reason"], "budget_tool_calls");

    let mut rejected_call_not_counted = Run::new();
    let started = send(
        &mut rejected_call_not_counted,
        &start_doc(
            OPENAI_MODEL,
            vec![weather_tool()],
            json!({"budgets": {"tool_calls_per_tool": 1}}),
        ),
    );
    let ok = send(
        &mut rejected_call_not_counted,
        &response(
            seq(model_call(&started)),
            json!([
                tool_call("c1", "get_weather", json!({"city": "Oslo"})),
                tool_call("c2", "get_weather", json!({"unit": "celsius"})),
            ]),
        ),
    );
    assert_eq!(types(&ok), ["model_responded", "tool_called"]);
    assert_eq!(tool_call_effect(&ok), 3);
}

#[test]
fn invalid_args_become_error_tool_message() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(OPENAI_MODEL, vec![weather_tool()], json!({})),
    );

    let ok = send(
        &mut run,
        &response(
            seq(model_call(&started)),
            json!([tool_call("c1", "get_weather", json!({"unit": "celsius"}))]),
        ),
    );

    assert_eq!(types(&ok), ["model_responded", "model_called"]);
    let messages = request(&ok)["messages"].as_array().unwrap().clone();
    assert_eq!(
        messages.last().unwrap(),
        &json!({
            "content": r#"{"error":"Invalid tool arguments: arguments.city: is required"}"#,
            "role": "tool",
            "tool_call_id": "c1",
        })
    );
}

fn thinking(text: &str) -> Value {
    json!({"type": "opaque", "provider": "anthropic", "value": {"type": "thinking", "thinking": text, "signature": "s"}})
}

fn small_window_runtime(context_window: u64) -> Value {
    json!({
        "models": {ANTHROPIC_MODEL: {"context_window": context_window, "max_output_tokens": 1}},
        "trim_margin_pct": 0,
    })
}

fn tool_turn(run: &mut Run, model_effect: u64, call_id: &str, thought: &str) -> [Value; 2] {
    let dispatched = send(
        run,
        &response(
            model_effect,
            json!([
                thinking(thought),
                tool_call(call_id, "get_weather", json!({"city": "Oslo"}))
            ]),
        ),
    );
    let returned = send(
        run,
        &tool_output(tool_call_effect(&dispatched), json!("x".repeat(3000))),
    );
    [dispatched, returned]
}

#[test]
fn trim_drops_oldest_groups_and_journals() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(
            ANTHROPIC_MODEL,
            vec![weather_tool()],
            small_window_runtime(1801),
        ),
    );
    let [_, second] = tool_turn(&mut run, seq(model_call(&started)), "c1", "first");
    assert_eq!(types(&second), ["tool_returned", "model_called"]);

    let [_, third] = tool_turn(&mut run, seq(model_call(&second)), "c2", "second");

    assert_eq!(
        entry_texts(&third)[1],
        r#"{"dropped":2,"from_seq":2,"seq":9,"to_seq":4,"type":"history_trimmed","v":0}"#
    );
    assert_eq!(
        types(&third),
        ["tool_returned", "history_trimmed", "model_called"]
    );
    let messages = request(&third)["messages"].clone();
    assert_eq!(messages.as_array().unwrap().len(), 3);
    assert_eq!(messages[0]["content"][0]["text"], "hi");
    assert_eq!(
        messages[1]["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|block| block["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["tool_use"]
    );
    assert_eq!(messages[1]["content"][0]["id"], "c2");
    assert_eq!(messages[2]["content"][0]["tool_use_id"], "c2");
    assert!(!request(&third).to_string().contains("first"));
    assert!(!request(&third).to_string().contains("second"));

    let too_large = send(
        &mut Run::new(),
        &start_doc(
            ANTHROPIC_MODEL,
            vec![weather_tool()],
            small_window_runtime(20),
        ),
    );
    assert_eq!(types(&too_large), ["run_started", "run_stopped"]);
    assert_eq!(last_entry(&too_large)["reason"], "context_too_large");
    assert!(effects(&too_large).is_empty());
    assert_eq!(too_large["status"], "stopped");
}

type CallsReply = fn(&[&str]) -> String;

fn openai_calls(ids: &[&str]) -> String {
    let calls: Vec<Value> = ids
        .iter()
        .map(|id| {
            json!({
                "id": id,
                "type": "function",
                "function": {"name": "get_weather", "arguments": r#"{"city":"Oslo"}"#},
            })
        })
        .collect();
    json!({
        "choices": [{"finish_reason": "tool_calls", "message": {"content": null, "tool_calls": calls}}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    })
    .to_string()
}

fn anthropic_calls(ids: &[&str]) -> String {
    let calls: Vec<Value> = ids
        .iter()
        .map(|id| json!({"type": "tool_use", "id": id, "name": "get_weather", "input": {"city": "Oslo"}}))
        .collect();
    json!({
        "content": calls,
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    })
    .to_string()
}

#[test]
fn decoded_reply_with_an_empty_or_repeated_tool_call_id_is_an_invalid_response() {
    let replies: [(&str, CallsReply); 2] = [
        (OPENAI_MODEL, openai_calls),
        (ANTHROPIC_MODEL, anthropic_calls),
    ];
    for (model, reply) in replies {
        for ids in [&["c1", "c1"][..], &[""][..]] {
            let mut run = Run::new();
            let started = send(&mut run, &start_doc(model, vec![weather_tool()], json!({})));

            let replied = send(&mut run, &http(seq(model_call(&started)), 200, &reply(ids)));

            assert_eq!(replied["status"], "suspended", "{model} {ids:?}");
            assert_eq!(
                last_entry(&replied)["reason"],
                "provider_response_invalid",
                "{model} {ids:?}"
            );
        }
    }
}

#[test]
fn trim_keeps_every_seed_turn_before_the_first_assistant_turn() {
    let mut start = start_doc(
        OPENAI_MODEL,
        Vec::new(),
        json!({
            "models": {OPENAI_MODEL: {"context_window": 1801, "max_output_tokens": 1}},
            "trim_margin_pct": 0,
        }),
    );
    start["v"] = json!(2);
    start["tenant"] = json!("acme");
    start["seed"] = json!([
        {"role": "user", "text": "first user turn"},
        {"role": "user", "text": "second user turn"},
        {"role": "assistant", "text": "x".repeat(3000)},
        {"role": "user", "text": "third user turn"},
        {"role": "assistant", "text": "y".repeat(3000)},
        {"role": "user", "text": "last user turn"},
    ]);

    let started = send(&mut Run::new(), &start);

    assert_eq!(
        types(&started),
        ["run_started", "history_trimmed", "model_called"]
    );
    assert_eq!(entries(&started)[1]["dropped"], 2);
    let sent = request(&started)["messages"].to_string();
    assert!(sent.contains("second user turn"), "{sent}");
    assert!(!sent.contains("third user turn"), "{sent}");
}

#[test]
fn trim_strips_reasoning_of_the_only_group_without_dropping_it() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(
            ANTHROPIC_MODEL,
            vec![weather_tool()],
            small_window_runtime(1801),
        ),
    );
    let dispatched = send(
        &mut run,
        &response(
            seq(model_call(&started)),
            json!([
                thinking(&"t".repeat(6000)),
                tool_call("c1", "get_weather", json!({"city": "Oslo"}))
            ]),
        ),
    );
    let returned = send(
        &mut run,
        &tool_output(tool_call_effect(&dispatched), json!("sunny")),
    );

    assert_eq!(
        entry_texts(&returned)[1],
        r#"{"dropped":0,"seq":5,"type":"history_trimmed","v":0}"#
    );
    assert_eq!(
        types(&returned),
        ["tool_returned", "history_trimmed", "model_called"]
    );
    let messages = request(&returned)["messages"].clone();
    assert_eq!(messages.as_array().unwrap().len(), 3);
    assert_eq!(
        messages[1]["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|block| block["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["tool_use"]
    );
    assert_eq!(messages[2]["content"][0]["tool_use_id"], "c1");
}

fn neutral_len(value: Value) -> u64 {
    value.to_string().len() as u64
}

fn estimate(bytes: u64) -> u64 {
    bytes.div_ceil(3)
}

#[test]
fn missing_usage_estimated_and_not_calibrating() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(OPENAI_MODEL, vec![weather_tool()], json!({})),
    );
    let call = tool_call("c1", "get_weather", json!({"city": "Oslo"}));
    let reported_estimate = json!({
        "type": "model_result",
        "effect": seq(model_call(&started)),
        "response": {
            "content": [call.clone()],
            "usage": {"input_tokens": 999_999, "output_tokens": 1, "estimated": true},
        },
    });
    let dispatched = send(&mut run, &reported_estimate);
    let second = send(
        &mut run,
        &tool_output(tool_call_effect(&dispatched), json!("sunny")),
    );

    let reply = send(
        &mut run,
        &response(
            seq(model_call(&second)),
            json!([{"type": "text", "text": "done"}]),
        ),
    );

    let request_bytes = weather_fixed_bytes() + weather_turn_bytes(&call);
    assert_eq!(
        entries(&reply)[0]["response"]["usage"],
        json!({
            "estimated": true,
            "input_tokens": estimate(request_bytes),
            "output_tokens": estimate(done_reply_bytes()),
        })
    );
    assert_eq!(
        reply["result"]["usage"]["input_tokens"],
        json!(999_999 + estimate(request_bytes))
    );
}

fn weather_fixed_bytes() -> u64 {
    neutral_len(json!("be brief"))
        + neutral_len(json!([{
            "description": "Weather",
            "name": "get_weather",
            "parameters": weather_tool()["parameters"],
        }]))
}

fn user_hi_bytes() -> u64 {
    neutral_len(json!({"content": [{"text": "hi", "type": "text"}], "role": "user"}))
}

fn weather_turn_bytes(call: &Value) -> u64 {
    user_hi_bytes()
        + neutral_len(json!({"content": [call], "role": "assistant"}))
        + neutral_len(json!({"call_id": "c1", "output": "sunny", "role": "tool"}))
}

fn done_reply_bytes() -> u64 {
    neutral_len(json!({"content": [{"text": "done", "type": "text"}], "role": "assistant"}))
}

#[test]
fn reported_usage_recalibrates_the_model_ratio() {
    let mut run = Run::new();
    let started = send(
        &mut run,
        &start_doc(OPENAI_MODEL, vec![weather_tool()], json!({})),
    );
    let call = tool_call("c1", "get_weather", json!({"city": "Oslo"}));
    let one_token_per_byte = weather_fixed_bytes() + user_hi_bytes();
    let dispatched = send(
        &mut run,
        &json!({
            "type": "model_result",
            "effect": seq(model_call(&started)),
            "response": {
                "content": [call.clone()],
                "usage": {"input_tokens": one_token_per_byte, "output_tokens": 1},
            },
        }),
    );
    let second = send(
        &mut run,
        &tool_output(tool_call_effect(&dispatched), json!("sunny")),
    );

    let reply = send(
        &mut run,
        &response(
            seq(model_call(&second)),
            json!([{"type": "text", "text": "done"}]),
        ),
    );

    assert_eq!(
        entries(&reply)[0]["response"]["usage"],
        json!({
            "estimated": true,
            "input_tokens": weather_fixed_bytes() + weather_turn_bytes(&call),
            "output_tokens": done_reply_bytes(),
        })
    );
}

#[test]
fn replay_reproduces_provider_journal() {
    let mut run = Run::new();
    let runtime = json!({
        "fallback": [OPENAI_MODEL],
        "models": {
            ANTHROPIC_MODEL: {"context_window": 1801, "max_output_tokens": 1},
            OPENAI_MODEL: {"context_window": 1801, "max_output_tokens": 1},
        },
        "retry": {"max_retries": 1},
        "trim_margin_pct": 0,
    });
    let started = send(
        &mut run,
        &start_doc(ANTHROPIC_MODEL, vec![weather_tool()], runtime),
    );
    let [dispatched, turn] = tool_turn(&mut run, seq(model_call(&started)), "c1", "first");
    let retry = send(
        &mut run,
        &http_with_random(seq(model_call(&turn)), 503, OVERLOADED_BODY, HALF_RANDOM),
    );
    let fallback = send(
        &mut run,
        &http(seq(model_call(&retry)), 503, OVERLOADED_BODY),
    );
    let [redispatched, trimmed] = tool_turn(&mut run, seq(model_call(&fallback)), "c2", "second");
    assert!(types(&trimmed).contains(&"history_trimmed".to_owned()));
    let completed = send(
        &mut run,
        &response(
            seq(model_call(&trimmed)),
            json!([{"type": "text", "text": "done"}]),
        ),
    );
    assert_eq!(completed["status"], "completed");
    let docs = [
        started,
        dispatched,
        turn,
        retry,
        fallback,
        redispatched,
        trimmed,
        completed,
    ];
    let journal: Vec<String> = docs.iter().flat_map(entry_texts).collect();

    for length in 1..=journal.len() {
        let resumed = send(
            &mut Run::new(),
            &json!({"type": "resume", "journal": &journal[..length]}),
        );
        let produced = entry_texts(&resumed);
        assert_eq!(
            [&journal[..length], &produced[..]].concat(),
            journal[..length + produced.len()],
            "prefix {length}"
        );
        assert_eq!(resumed["providers"], json!(["anthropic", "openai"]));
    }
    let mut boundary = 0;
    for doc in &docs {
        boundary += entry_texts(doc).len();
        let resumed = send(
            &mut Run::new(),
            &json!({"type": "resume", "journal": &journal[..boundary]}),
        );
        assert_eq!(resumed["effects"], doc["effects"], "boundary {boundary}");
        assert_eq!(resumed["status"], doc["status"]);
        assert_eq!(resumed["result"], doc["result"]);
    }
}

#[test]
fn events_carry_no_payload() {
    let mut run = Run::new();
    let mut pay_tool = weather_tool();
    pay_tool["name"] = json!("pay");
    pay_tool["requires_approval"] = json!(true);
    let started = send(
        &mut run,
        &start_doc(OPENAI_MODEL, vec![weather_tool(), pay_tool], json!({})),
    );
    let dispatched = send(
        &mut run,
        &response(
            seq(model_call(&started)),
            json!([
                tool_call("c1", "get_weather", json!({"city": "secret-city"})),
                tool_call("c2", "pay", json!({"city": "secret-city"})),
            ]),
        ),
    );
    let [weather, pay] = effects(&dispatched).as_slice() else {
        panic!("expected two effects: {dispatched}");
    };
    let returned = send(&mut run, &tool_output(seq(weather), json!("secret-output")));
    let decided = send(
        &mut run,
        &json!({"type": "approval", "effect": seq(pay), "approved": false, "reason": "secret-reason"}),
    );
    let completed = send(
        &mut run,
        &response(
            seq(model_call(&decided)),
            json!([{"type": "text", "text": "secret-final"}]),
        ),
    );
    assert_eq!(completed["status"], "completed");

    assert_eq!(
        returned["events"],
        json!([{"effect": seq(weather), "error": false, "seq": 5, "type": "tool_returned"}])
    );
    assert_eq!(
        decided["events"][0],
        json!({"approved": false, "effect": seq(pay), "seq": 6, "type": "approval_decided"})
    );
    for doc in [&started, &dispatched, &returned, &decided, &completed] {
        let events = doc["events"].to_string();
        assert!(!events.contains("secret"), "payload in events: {events}");
    }
}

#[test]
fn v0_run_rejects_runtime_fields_and_stopped_rejects_input() {
    let mut v0 = Run::new();
    let mut start = start_doc("m", vec![], json!({}));
    start["agent"].as_object_mut().unwrap().remove("runtime");
    let started = send(&mut v0, &start);
    for key in ["events", "providers", "result"] {
        assert!(started.get(key).is_none(), "v0 doc has {key}");
    }
    let effect = seq(model_call(&started));
    let reply_with = |key: &str, value: Value| {
        let mut reply = response(effect, json!([]));
        reply["response"][key] = value;
        reply
    };
    for input in [
        http(effect, 200, "{}"),
        json!({"type": "model_result", "effect": effect, "failure": "timeout", "random": 0}),
        reply_with("stop", json!("end")),
        reply_with("usage", json!({"input_tokens": 1, "output_tokens": 1})),
    ] {
        assert_eq!(error_kind(&mut v0, &input), "invalid_input", "{input}");
    }
    assert_eq!(
        error_kind(&mut v0, &json!({"type": "continue"})),
        "unexpected_input"
    );

    let mut stopped = Run::new();
    let started = send(
        &mut stopped,
        &start_doc(OPENAI_MODEL, vec![weather_tool()], json!({})),
    );
    let effect = seq(model_call(&started));
    let ok = send(
        &mut stopped,
        &http(effect, 200, &fixture("openai-length.json")),
    );
    assert_eq!(ok["status"], "stopped");
    for input in [
        http(effect, 200, &fixture("openai-text.json")),
        tool_output(effect + 1, json!("x")),
        json!({"type": "continue"}),
    ] {
        assert_eq!(
            error_kind(&mut stopped, &input),
            "unexpected_input",
            "{input}"
        );
    }
}
