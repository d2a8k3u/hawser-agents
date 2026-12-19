use hawser_agents_core::Run;
use serde_json::{Value, json};

const DEPTH_MAX: usize = 64;

fn nested(depth: usize) -> Value {
    (1..depth).fold(json!({}), |inner, _| json!({ "a": inner }))
}

fn send(run: &mut Run, input: &Value) -> Value {
    let doc: Value =
        serde_json::from_str(&run.handle_json(&serde_json::to_vec(input).unwrap())).unwrap();
    doc
}

fn ok(doc: Value) -> Value {
    doc.get("ok")
        .unwrap_or_else(|| panic!("rejected: {doc}"))
        .clone()
}

fn only_effect(ok: &Value) -> Value {
    let [effect] = ok["effects"].as_array().unwrap().as_slice() else {
        panic!("expected one effect: {ok}");
    };
    effect.clone()
}

fn assert_request_reparses(model_call: &Value) {
    assert_eq!(model_call["type"], "model_call");
    let request = model_call["request"].as_str().unwrap();
    serde_json::from_str::<Value>(request)
        .unwrap_or_else(|error| panic!("request does not re-parse: {error}"));
}

struct Provider {
    model: &'static str,
    reply: fn(&Value) -> String,
}

fn openai_reply(arguments: &Value) -> String {
    json!({
        "choices": [{
            "finish_reason": "tool_calls",
            "message": {"content": null, "tool_calls": [{
                "id": "c1",
                "type": "function",
                "function": {"name": "deep", "arguments": arguments.to_string()},
            }]},
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    })
    .to_string()
}

fn anthropic_reply(arguments: &Value) -> String {
    json!({
        "content": [{"type": "tool_use", "id": "c1", "name": "deep", "input": arguments}],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    })
    .to_string()
}

const PROVIDERS: [Provider; 2] = [
    Provider {
        model: "gpt-5.5",
        reply: openai_reply,
    },
    Provider {
        model: "claude-haiku-4-5",
        reply: anthropic_reply,
    },
];

fn entry_texts(ok: &Value) -> Vec<String> {
    ok["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn reply_with_arguments(provider: &Provider, arguments: &Value) -> (Run, Value) {
    let (run, replied, _) = journaled_reply_with_arguments(provider, arguments);
    (run, replied)
}

fn journaled_reply_with_arguments(
    provider: &Provider,
    arguments: &Value,
) -> (Run, Value, Vec<String>) {
    let mut run = Run::new();
    let started = ok(send(
        &mut run,
        &json!({
            "type": "start",
            "run_id": "r1",
            "agent": {
                "name": "a",
                "model": provider.model,
                "instructions": "",
                "tools": [{"name": "deep", "description": "d", "parameters": {"type": "object"}}],
                "runtime": {},
            },
            "input": "hi",
        }),
    ));
    let replied = ok(send(
        &mut run,
        &json!({
            "type": "model_result",
            "effect": only_effect(&started)["seq"],
            "http": {"status": 200, "headers": {}, "body": (provider.reply)(arguments)},
            "now_ms": 0,
            "random": 0,
        }),
    ));
    let journal = [&started, &replied]
        .into_iter()
        .flat_map(entry_texts)
        .collect();
    (run, replied, journal)
}

fn tool_result(effect: &Value, output: Value) -> Value {
    json!({"type": "tool_result", "effect": effect["seq"], "output": output})
}

#[test]
fn arguments_and_output_depth_limited_to_64() {
    for provider in &PROVIDERS {
        for depth in 60..=DEPTH_MAX + 1 {
            let (mut run, replied) = reply_with_arguments(provider, &nested(depth));
            let effect = only_effect(&replied);
            if depth <= DEPTH_MAX {
                assert_eq!(
                    effect["type"], "tool_call",
                    "{} depth {depth}",
                    provider.model
                );
                let next = ok(send(&mut run, &tool_result(&effect, nested(depth))));
                assert_request_reparses(&only_effect(&next));
            } else {
                assert_request_reparses(&effect);
                let request: Value =
                    serde_json::from_str(effect["request"].as_str().unwrap()).unwrap();
                assert!(
                    request
                        .to_string()
                        .contains("Invalid tool arguments: arguments: exceeds 64 nesting levels"),
                    "{} depth {depth}",
                    provider.model
                );
            }
        }

        let (mut run, replied) = reply_with_arguments(provider, &nested(1));
        let effect = only_effect(&replied);
        let rejected = send(&mut run, &tool_result(&effect, nested(DEPTH_MAX + 1)));
        assert_eq!(
            rejected["error"]["kind"], "invalid_input",
            "{}: {rejected}",
            provider.model
        );
        let brackets_in_strings = json!({"a": format!("{}\"{}", "{[".repeat(80), "\\")});
        let accepted = ok(send(&mut run, &tool_result(&effect, brackets_in_strings)));
        assert_request_reparses(&only_effect(&accepted));
    }
}

const DEEPEST_PARSABLE_BODY: usize = 127;

#[test]
fn deep_arguments_never_leave_a_journal_that_cannot_resume() {
    for provider in &PROVIDERS {
        for depth in DEPTH_MAX..=DEEPEST_PARSABLE_BODY {
            let (_, _, journal) = journaled_reply_with_arguments(provider, &nested(depth));
            let resume = json!({"type": "resume", "journal": journal});

            let resumed = send(&mut Run::new(), &resume);

            assert!(
                resumed.get("ok").is_some(),
                "{} depth {depth}: {resumed}",
                provider.model
            );
        }
    }
}
