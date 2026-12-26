use std::collections::BTreeMap;

use hawser_agents_core::Run;
use hawser_agents_core::tree::child_run_id;
use serde_json::{Value, json};

const RUN_ID: &str = "wf1";
const SECRET: &str = "s3cr3t-value-0001";
const OUTPUT_CAP_BYTES: usize = 256 * 1024;
const STATE_CAP_BYTES: usize = 1024 * 1024;
const JSON_QUOTES: usize = 2;

fn agent(name: &str) -> Value {
    json!({"name": name, "model": "gpt-5.5", "instructions": "be brief", "tools": [], "runtime": {}})
}

fn tools() -> Value {
    json!([
        {
            "name": "lookup",
            "description": "Lookup",
            "parameters": {
                "type": "object",
                "properties": {"q": {"type": "string"}},
                "additionalProperties": false,
            },
        },
        {"name": "pay", "description": "Pay", "parameters": {"type": "object"}, "requires_approval": true},
        {"mcp": {"server": "docs", "tool": "search"}, "description": "Search", "parameters": {"type": "object"}},
        {"name": "records", "description": "Records", "parameters": {"type": "object"}, "redact": ["/ssn"]},
    ])
}

fn start_of(workflow: Value, input: Value) -> Value {
    json!({
        "type": "start",
        "v": 2,
        "run_id": RUN_ID,
        "tenant": "acme",
        "input": input,
        "workflow": workflow,
        "agents": {"writer": agent("writer")},
        "tools": tools(),
        "mcp_servers": ["docs"],
    })
}

fn with(mut document: Value, key: &str, value: Value) -> Value {
    document[key] = value;
    document
}

fn workflow(steps: Value) -> Value {
    json!({"name": "flow", "steps": steps})
}

fn collecting(steps: Value) -> Value {
    with(workflow(steps), "on_failure", json!("collect"))
}

fn tool_step(id: &str, tool: &str, input: &str) -> Value {
    json!({"kind": "tool", "id": id, "tool": tool, "input": input})
}

fn agent_step(id: &str, input: &str) -> Value {
    json!({"kind": "agent", "id": id, "agent": "writer", "input": input})
}

fn parallel(id: &str, steps: Value) -> Value {
    json!({"kind": "parallel", "id": id, "steps": steps})
}

fn for_each(id: &str, items: &str, step: Value) -> Value {
    json!({"kind": "for_each", "id": id, "items": items, "step": step})
}

fn tool_ok(effect: u64, output: Value) -> Value {
    json!({"type": "tool_result", "effect": effect, "output": output})
}

fn tool_failed(effect: u64) -> Value {
    json!({"type": "tool_result", "effect": effect, "error": {"message": "boom"}})
}

fn spent(model_calls: u64, steps: u64, tokens: u64) -> Value {
    json!({"model_calls": model_calls, "steps": steps, "tokens": tokens, "tools": {}})
}

fn child_completed(effect: u64, output: &str, spent: Value) -> Value {
    json!({"type": "child_result", "effect": effect, "status": "completed", "output": output, "spent": spent})
}

fn child_stopped(effect: u64, code: &str) -> Value {
    json!({"type": "child_result", "effect": effect, "status": "stopped", "code": code, "spent": spent(1, 1, 5)})
}

fn approval(effect: u64, approved: bool) -> Value {
    json!({"type": "approval", "effect": effect, "approved": approved})
}

fn resume(journal: &[String]) -> Value {
    json!({"type": "resume", "v": 2, "journal": journal})
}

fn handle(run: &mut Run, input: &Value) -> Value {
    let doc = run.handle_json(&serde_json::to_vec(input).unwrap());
    serde_json::from_str(&doc).unwrap()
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

fn output_of(ok: &Value) -> Value {
    assert_eq!(ok["status"], "completed", "{ok}");
    serde_json::from_str(ok["result"]["output"].as_str().unwrap()).unwrap()
}

fn stop_entry(ok: &Value) -> Value {
    assert_eq!(ok["status"], "stopped", "{ok}");
    entries(ok).pop().unwrap()
}

struct Flow {
    run: Run,
    inputs: Vec<Value>,
    input_seqs: Vec<usize>,
    journal: Vec<String>,
    outputs: Vec<Value>,
    emitted: Vec<Value>,
    pending: BTreeMap<u64, Value>,
    peak: usize,
}

impl Flow {
    fn start(start: &Value) -> Flow {
        let mut flow = Flow {
            run: Run::new(),
            inputs: Vec::new(),
            input_seqs: Vec::new(),
            journal: Vec::new(),
            outputs: Vec::new(),
            emitted: Vec::new(),
            pending: BTreeMap::new(),
            peak: 0,
        };
        flow.send(start);
        flow
    }

    fn send(&mut self, input: &Value) -> Value {
        let doc = handle(&mut self.run, input);
        let ok = doc
            .get("ok")
            .unwrap_or_else(|| panic!("input {input} rejected: {doc}"))
            .clone();
        self.inputs.push(input.clone());
        self.input_seqs.push(self.journal.len());
        self.journal.extend(entry_texts(&ok));
        if let Some(answered) = input.get("effect").and_then(Value::as_u64) {
            self.pending.remove(&answered);
        }
        for effect in ok["effects"].as_array().unwrap() {
            self.pending
                .insert(effect["seq"].as_u64().unwrap(), effect.clone());
            self.emitted.push(effect.clone());
        }
        self.peak = self.peak.max(self.pending.len());
        self.outputs.push(ok.clone());
        ok
    }

    fn rejected(&mut self, input: &Value) -> Value {
        handle(&mut self.run, input)["error"].clone()
    }

    fn last(&self) -> &Value {
        self.outputs.last().unwrap()
    }

    fn journaled(&self) -> Vec<Value> {
        self.journal
            .iter()
            .map(|entry| serde_json::from_str(entry).unwrap())
            .collect()
    }

    fn emitted_of(&self, effect_type: &str) -> Vec<Value> {
        self.emitted
            .iter()
            .filter(|effect| effect["type"] == effect_type)
            .cloned()
            .collect()
    }

    fn pending_seqs(&self) -> Vec<u64> {
        self.pending.keys().copied().collect()
    }

    fn pending_call(&self, call_id: &str) -> (u64, &Value) {
        self.pending
            .iter()
            .find(|(_, effect)| effect["call_id"] == call_id)
            .map(|(seq, effect)| (*seq, &effect["arguments"]))
            .unwrap_or_else(|| panic!("no pending effect for call {call_id}"))
    }

    fn answer_in_order(&mut self, order: &mut impl FnMut(usize) -> usize) {
        while !self.pending.is_empty() {
            let seqs = self.pending_seqs();
            let seq = seqs[order(seqs.len())];
            let effect = self.pending[&seq].clone();
            let answer = match effect["type"].as_str().unwrap() {
                "tool_call" => tool_ok(seq, json!({"from": effect["call_id"]})),
                "child_run" => {
                    child_completed(seq, effect["step"].as_str().unwrap(), spent(1, 1, 5))
                }
                other => panic!("no scripted answer for a {other} effect"),
            };
            self.send(&answer);
        }
    }
}

struct Shuffle(u64);

impl Shuffle {
    fn pick(&mut self, len: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % len as u64) as usize
    }
}

fn first(_len: usize) -> usize {
    0
}

fn assert_every_prefix_resumes_to_the_same_journal(flow: &Flow) {
    for cut in 1..=flow.journal.len() {
        let mut run = Run::new();
        let mut journal = flow.journal[..cut].to_vec();
        let resumed = handle(&mut run, &resume(&journal));
        journal.extend(entry_texts(&resumed["ok"]));
        for (input, &seq) in flow.inputs.iter().zip(&flow.input_seqs) {
            if seq >= cut {
                let doc = handle(&mut run, input);
                let ok = doc
                    .get("ok")
                    .unwrap_or_else(|| panic!("cut {cut}: input {input} rejected: {doc}"));
                journal.extend(entry_texts(ok));
            }
        }
        assert_eq!(journal, flow.journal, "cut after {cut} entries");
    }
}

fn budget_sharing_fan() -> Value {
    json!([parallel(
        "fan",
        json!([
            agent_step("first", "/input/text"),
            tool_step("find", "lookup", "/input/args"),
            agent_step("second", "/input/text"),
        ])
    )])
}

fn collected(step: Value, input: Value) -> Flow {
    Flow::start(&start_of(
        collecting(json!([parallel("fan", json!([step]))])),
        input,
    ))
}

#[test]
fn sequence_pointers() {
    let definition = workflow(json!([
        tool_step("find", "lookup", "/input/query"),
        agent_step("draft", "/steps/find"),
        agent_step("review", "/input/query"),
    ]));

    let mut flow = Flow::start(&start_of(definition, json!({"query": {"q": "rust"}})));

    assert_eq!(
        flow.journaled()[1..],
        [
            json!({"call_id": "find", "seq": 1, "tool": "lookup", "type": "tool_called", "v": 2}),
            json!({"effect": 1, "seq": 2, "step": "find", "type": "step_started", "v": 2}),
        ]
    );
    assert_eq!(
        flow.last()["effects"],
        json!([{
            "arguments": {"q": "rust"},
            "call_id": "find",
            "key": "acme/wf1/1",
            "seq": 1,
            "tool": "lookup",
            "type": "tool_call",
        }])
    );

    let drafting = flow.send(&tool_ok(1, json!("found text")));

    assert_eq!(
        entries(&drafting)[1..],
        [
            json!({
                "agent": "writer",
                "effect": 4,
                "mode": "step",
                "run_id": child_run_id(RUN_ID, 4),
                "seq": 4,
                "step": "draft",
                "type": "child_started",
                "v": 2,
            }),
            json!({"effect": 4, "seq": 5, "step": "draft", "type": "step_started", "v": 2}),
        ]
    );
    let child_run = &drafting["effects"][0];
    assert_eq!(
        (&child_run["type"], &child_run["mode"], &child_run["step"]),
        (&json!("child_run"), &json!("step"), &json!("draft"))
    );
    assert_eq!(child_run["start"]["input"], "found text");
    assert_eq!(child_run["start"]["agent"]["name"], "writer");
    assert_eq!(
        (
            &child_run["start"]["lineage"]["depth"],
            &child_run["start"]["lineage"]["hops"]
        ),
        (&json!(1), &json!(0))
    );

    let reviewing = flow.send(&child_completed(4, "a draft", spent(1, 1, 5)));

    assert_eq!(reviewing["effects"][0]["start"]["input"], r#"{"q":"rust"}"#);

    let completed = flow.send(&child_completed(7, "approved", spent(1, 1, 5)));

    assert_eq!(
        entries(&completed)[1],
        json!({"output": "\"approved\"", "seq": 10, "type": "run_completed", "v": 2})
    );
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["result"]["output"], "\"approved\"");
    let children: Vec<(&Value, &Value)> = completed["result"]["children"]
        .as_array()
        .unwrap()
        .iter()
        .map(|child| (&child["mode"], &child["status"]))
        .collect();
    assert_eq!(children, [(&json!("step"), &json!("completed")); 2]);
}

#[test]
fn branch_first_match_and_default() {
    let is_text = json!({"type": "string"});
    let is_go = json!({"enum": ["go"]});
    let rows = [
        (&is_text, &is_go, json!("go"), json!(0), "first"),
        (&is_go, &is_text, json!("stop"), json!(1), "second"),
        (&is_text, &is_go, json!(7), json!("default"), "fallback"),
    ];
    for (when_first, when_second, probe, taken, started) in rows {
        let definition = workflow(json!([{
            "kind": "branch",
            "id": "route",
            "cases": [
                {"when": when_first, "at": "/input/probe", "steps": [tool_step("first", "lookup", "/input/args")]},
                {"when": when_second, "at": "/input/probe", "steps": [tool_step("second", "lookup", "/input/args")]},
            ],
            "default": [tool_step("fallback", "lookup", "/input/args")],
        }]));

        let flow = Flow::start(&start_of(definition, json!({"probe": probe, "args": {}})));

        assert_eq!(
            flow.journaled()[1],
            json!({"case": taken, "seq": 1, "step": "route", "type": "branch_taken", "v": 2}),
            "probe {probe}"
        );
        let called: Vec<&Value> = flow
            .emitted
            .iter()
            .map(|effect| &effect["call_id"])
            .collect();
        assert_eq!(called, [&json!(started)], "probe {probe}");
    }
}

#[test]
fn parallel_order_under_shuffled_results() {
    let steps: Vec<Value> = (0..5)
        .map(|index| tool_step(&format!("t{index}"), "lookup", "/input"))
        .collect();
    let expected: Vec<Value> = (0..5)
        .map(|index| json!({"from": format!("t{index}")}))
        .collect();

    for seed in 1..=20 {
        let mut shuffle = Shuffle(seed);
        let mut flow = Flow::start(&start_of(
            workflow(json!([parallel("fan", json!(steps))])),
            json!({}),
        ));
        assert_eq!(flow.pending.len(), 5);

        flow.answer_in_order(&mut |len| shuffle.pick(len));

        assert_eq!(output_of(flow.last()), json!(expected), "seed {seed}");
    }
}

#[test]
fn in_flight_never_exceeds_cap() {
    let items: Vec<u64> = (0..40).collect();
    let definition = with(
        with(
            workflow(json!([for_each(
                "each",
                "/input/items",
                tool_step("work", "lookup", "/input/args")
            )])),
            "max_concurrency",
            json!(3),
        ),
        "budgets",
        json!({"tool_calls_per_tool": 40}),
    );
    let start = start_of(definition, json!({"items": items, "args": {}}));

    for seed in 1..=100 {
        let mut shuffle = Shuffle(seed);
        let mut flow = Flow::start(&start);

        flow.answer_in_order(&mut |len| shuffle.pick(len));

        assert_eq!(flow.peak, 3, "seed {seed}");
        let fan_in = output_of(flow.last());
        let call_ids: Vec<Value> = (0..40)
            .map(|index| json!({"from": format!("work[{index}]")}))
            .collect();
        assert_eq!(fan_in, json!(call_ids), "seed {seed}");
    }
}

#[test]
fn for_each_100_ok_101_fails() {
    let each = || {
        for_each(
            "each",
            "/input/items",
            tool_step("work", "lookup", "/input/args"),
        )
    };
    let input = |count: usize| json!({"items": vec![0; count], "args": {}, "text": "not a list"});

    let at_limit = Flow::start(&start_of(workflow(json!([each()])), input(100)));
    assert_eq!(at_limit.last()["status"], "running");
    assert_eq!(at_limit.pending.len(), 8);

    let past_limit = Flow::start(&start_of(workflow(json!([each()])), input(101)));
    assert_eq!(
        stop_entry(past_limit.last()),
        json!({"reason": "step_failed", "seq": 1, "step": "each", "type": "run_stopped", "v": 2})
    );
    assert_eq!(past_limit.emitted, Vec::<Value>::new());

    let too_many = collected(each(), input(101));
    assert_eq!(
        output_of(too_many.last()),
        json!([{"error": {"code": "for_each_too_many_items"}}])
    );
    let not_a_list = collected(
        for_each(
            "each",
            "/input/text",
            tool_step("work", "lookup", "/input/args"),
        ),
        input(1),
    );
    assert_eq!(
        output_of(not_a_list.last()),
        json!([{"error": {"code": "for_each_items_not_array"}}])
    );
}

fn steps_in_order(id: &str, steps: Value) -> Value {
    json!({"kind": "branch", "id": id, "cases": [], "default": steps})
}

#[test]
fn for_each_step_reads_its_item_and_only_the_fan_in_reaches_shared_state() {
    let definition = with(
        workflow(json!([for_each(
            "each",
            "/input/docs",
            tool_step("work", "lookup", "/item")
        )])),
        "output",
        json!("/steps"),
    );
    let mut flow = Flow::start(&start_of(
        definition,
        json!({"docs": [{"q": "a"}, {"q": "b"}]}),
    ));

    assert_eq!(flow.pending_call("work[0]").1, &json!({"q": "a"}));
    assert_eq!(flow.pending_call("work[1]").1, &json!({"q": "b"}));
    flow.answer_in_order(&mut first);

    assert_eq!(
        output_of(flow.last()),
        json!({"each": [{"from": "work[0]"}, {"from": "work[1]"}]})
    );
}

#[test]
fn for_each_items_keep_their_own_step_outputs() {
    let definition = workflow(json!([for_each(
        "each",
        "/input/docs",
        steps_in_order(
            "chain",
            json!([
                tool_step("first", "lookup", "/item"),
                tool_step("between", "lookup", "/item"),
                tool_step("last", "lookup", "/steps/first"),
            ])
        )
    )]));
    let mut flow = Flow::start(&start_of(
        definition,
        json!({"docs": [{"q": "a"}, {"q": "b"}]}),
    ));

    for (call_id, output) in [
        ("first[0]", json!({"q": "from item 0"})),
        ("first[1]", json!({"q": "from item 1"})),
        ("between[0]", json!({})),
        ("between[1]", json!({})),
    ] {
        let (seq, _) = flow.pending_call(call_id);
        flow.send(&tool_ok(seq, output));
    }

    assert_eq!(flow.pending_call("last[0]").1, &json!({"q": "from item 0"}));
    assert_eq!(flow.pending_call("last[1]").1, &json!({"q": "from item 1"}));
}

#[test]
fn nested_for_each_reads_the_innermost_item() {
    let definition = workflow(json!([for_each(
        "groups",
        "/input/groups",
        for_each("members", "/item", tool_step("work", "lookup", "/item"))
    )]));
    let mut flow = Flow::start(&start_of(
        definition,
        json!({"groups": [[{"q": "a"}, {"q": "b"}], [{"q": "c"}]]}),
    ));

    assert_eq!(flow.pending_call("work[0][1]").1, &json!({"q": "b"}));
    assert_eq!(flow.pending_call("work[1][0]").1, &json!({"q": "c"}));
    flow.answer_in_order(&mut first);

    assert_eq!(
        output_of(flow.last()),
        json!([
            [{"from": "work[0][0]"}, {"from": "work[0][1]"}],
            [{"from": "work[1][0]"}]
        ])
    );
}

#[test]
fn for_each_step_sees_shared_state_with_its_item_and_its_own_outputs() {
    let definition = workflow(json!([
        tool_step("top", "lookup", "/input/args"),
        for_each(
            "each",
            "/input/docs",
            steps_in_order(
                "chain",
                json!([
                    tool_step("inner", "lookup", "/item"),
                    tool_step("whole", "pay", ""),
                ])
            )
        ),
    ]));
    let input = json!({"args": {}, "docs": [{"q": "a"}]});
    let mut flow = Flow::start(&start_of(definition, input.clone()));
    flow.send(&tool_ok(1, json!("shared")));
    let (inner, _) = flow.pending_call("inner[0]");

    flow.send(&tool_ok(inner, json!("local")));

    assert_eq!(
        flow.pending_call("whole[0]").1,
        &json!({
            "input": input,
            "item": {"q": "a"},
            "steps": {"inner": "local", "top": "shared"},
        })
    );
}

#[test]
fn for_each_result_is_the_step_output_even_when_written_over_the_item() {
    let writing_over_item = with(
        tool_step("work", "lookup", "/item"),
        "output",
        json!("/item"),
    );
    let definition = workflow(json!([for_each("each", "/input/docs", writing_over_item)]));
    let mut flow = Flow::start(&start_of(definition, json!({"docs": [{"q": "a"}]})));

    let completed = flow.send(&tool_ok(1, json!("found")));

    assert_eq!(output_of(&completed), json!(["found"]));
}

#[test]
fn for_each_item_view_cap() {
    const ITEM_PAD: usize = 1000;
    let input =
        |fill: usize| json!({"args": {}, "fill": "a".repeat(fill), "docs": ["a".repeat(ITEM_PAD)]});
    let view_bytes = |fill: usize| {
        let state = json!({"input": input(fill), "steps": {}});
        let item = json!("a".repeat(ITEM_PAD));
        let written = json!({"steps": {"work": "x"}});
        [state, item, written]
            .iter()
            .map(|part| part.to_string().len())
            .sum::<usize>()
    };
    let fill_to_cap = STATE_CAP_BYTES - view_bytes(0);
    assert_eq!(view_bytes(fill_to_cap), STATE_CAP_BYTES);
    let run_with = |fill: usize| {
        let each = for_each(
            "each",
            "/input/docs",
            tool_step("work", "lookup", "/input/args"),
        );
        let mut flow = Flow::start(&start_of(collecting(json!([each])), input(fill)));
        output_of(&flow.send(&tool_ok(1, json!("x"))))
    };

    assert_eq!(run_with(fill_to_cap), json!([{"ok": "x"}]));
    assert_eq!(
        run_with(fill_to_cap + 1),
        json!([{"error": {"code": "step_output_too_large"}}])
    );
}

#[test]
fn fail_fast_closes_children() {
    let definition = workflow(json!([parallel(
        "fan",
        json!([
            agent_step("left", "/input/text"),
            agent_step("right", "/input/text"),
            tool_step("bad", "lookup", "/input/args"),
            tool_step("slow", "lookup", "/input/args"),
        ])
    )]));
    let mut flow = Flow::start(&start_of(definition, json!({"text": "hi", "args": {}})));
    assert_eq!(flow.pending_seqs(), [1, 3, 5, 7]);

    let closing = flow.send(&tool_failed(5));

    assert_eq!(
        entries(&closing)[1..],
        [
            json!({"effect": 1, "run_id": child_run_id(RUN_ID, 1), "seq": 10, "type": "close_child", "v": 2}),
            json!({"effect": 3, "run_id": child_run_id(RUN_ID, 3), "seq": 11, "type": "close_child", "v": 2}),
        ]
    );
    assert_eq!(
        closing["effects"],
        json!([
            {"run_id": child_run_id(RUN_ID, 1), "seq": 10, "type": "close_child"},
            {"run_id": child_run_id(RUN_ID, 3), "seq": 11, "type": "close_child"},
        ])
    );
    assert_eq!(closing["status"], "running");
    assert_eq!(
        flow.rejected(&tool_ok(7, json!({})))["kind"],
        "unexpected_input"
    );

    let still_closing = flow.send(&child_stopped(1, "closed"));
    assert_eq!(still_closing["status"], "running");
    let stopped = flow.send(&child_stopped(3, "closed"));

    assert_eq!(
        stop_entry(&stopped),
        json!({"reason": "step_failed", "seq": 14, "step": "bad", "type": "run_stopped", "v": 2})
    );
    assert_eq!(stopped["result"]["reason"], "step_failed");
    assert_eq!(flow.emitted_of("tool_call").len(), 2);
}

#[test]
fn collect_per_item() {
    let definition = collecting(json!([for_each(
        "each",
        "/input/docs",
        agent_step("summarise", "/input/text")
    )]));
    let mut flow = Flow::start(&start_of(
        definition,
        json!({"docs": [1, 2, 3], "text": "hi"}),
    ));
    assert_eq!(flow.pending_seqs(), [1, 3, 5]);

    flow.send(&child_stopped(3, "budget_steps"));
    flow.send(&child_completed(5, "c", spent(1, 1, 5)));
    let completed = flow.send(&child_completed(1, "a", spent(1, 1, 5)));

    assert_eq!(
        output_of(&completed),
        json!([{"ok": "a"}, {"error": {"code": "budget_steps"}}, {"ok": "c"}])
    );
}

#[test]
fn state_and_output_caps() {
    let big = || tool_step("big", "lookup", "/input/args");
    let text_of = |canonical_bytes: usize| json!("a".repeat(canonical_bytes - JSON_QUOTES));
    let run_big = |input: Value, output: Value| {
        let mut flow = Flow::start(&start_of(workflow(json!([big()])), input));
        flow.send(&tool_ok(1, output))
    };

    let output_at_cap = run_big(json!({"args": {}}), text_of(OUTPUT_CAP_BYTES));
    assert_eq!(output_at_cap["status"], "completed");
    let output_past_cap = run_big(json!({"args": {}}), text_of(OUTPUT_CAP_BYTES + 1));
    assert_eq!(
        stop_entry(&output_past_cap),
        json!({"reason": "step_failed", "seq": 4, "step": "big", "type": "run_stopped", "v": 2})
    );

    let padded = |pad: usize| json!({"args": {}, "pad": "a".repeat(pad)});
    let final_state_bytes = |pad: usize| {
        json!({"input": padded(pad), "steps": {"big": "x"}})
            .to_string()
            .len()
    };
    let pad_to_cap = STATE_CAP_BYTES - final_state_bytes(0);
    assert_eq!(final_state_bytes(pad_to_cap), STATE_CAP_BYTES);
    let state_at_cap = run_big(padded(pad_to_cap), json!("x"));
    assert_eq!(state_at_cap["status"], "completed");
    let state_past_cap = run_big(padded(pad_to_cap + 1), json!("x"));
    assert_eq!(stop_entry(&state_past_cap)["reason"], "step_failed");

    let mut too_large = collected(big(), json!({"args": {}}));
    let collected_code = too_large.send(&tool_ok(1, text_of(OUTPUT_CAP_BYTES + 1)));
    assert_eq!(
        output_of(&collected_code),
        json!([{"error": {"code": "step_output_too_large"}}])
    );
}

#[test]
fn output_pointer_never_replaces_an_array_it_cannot_index() {
    let writing_at = |pointer: &str| {
        workflow(json!([
            with(
                tool_step("list", "lookup", "/input/args"),
                "output",
                json!("/results")
            ),
            with(
                tool_step("put", "lookup", "/input/args"),
                "output",
                json!(pointer)
            ),
        ]))
    };
    let run_to_the_end = |pointer: &str| {
        let mut flow = Flow::start(&start_of(writing_at(pointer), json!({"args": {}})));
        let first = flow.pending_seqs()[0];
        flow.send(&tool_ok(first, json!(["kept", "also kept"])));
        let second = flow.pending_seqs()[0];
        flow.send(&tool_ok(second, json!("written")))
    };

    assert_eq!(
        run_to_the_end("/results/1")["status"],
        "completed",
        "an index inside the array overwrites that element"
    );
    for off_the_array in ["/results/2", "/results/-", "/results/01"] {
        let stopped = run_to_the_end(off_the_array);

        assert_eq!(
            (
                &stop_entry(&stopped)["reason"],
                &stop_entry(&stopped)["step"]
            ),
            (&json!("step_failed"), &json!("put")),
            "{off_the_array}"
        );
    }
}

#[test]
fn state_cap_counts_nested_added_and_replaced_outputs_exactly() {
    let writing = |id: &str, output: &str| {
        with(
            tool_step(id, "lookup", "/input/args"),
            "output",
            json!(output),
        )
    };
    let definition = workflow(json!([
        writing("a", "/steps/a"),
        writing("b", "/steps/b"),
        writing("c", "/out/deep/c"),
        writing("d", "/out/deep/c"),
    ]));
    let padded = |pad: usize| json!({"args": {}, "pad": "a".repeat(pad)});
    let final_state_bytes = |pad: usize| {
        json!({
            "input": padded(pad),
            "out": {"deep": {"c": "longer"}},
            "steps": {"a": "x", "b": "y"},
        })
        .to_string()
        .len()
    };
    let pad_to_cap = STATE_CAP_BYTES - final_state_bytes(0);
    let run_with = |pad: usize| {
        let mut flow = Flow::start(&start_of(definition.clone(), padded(pad)));
        for output in ["x", "y", "z", "longer"] {
            let seq = flow.pending_seqs()[0];
            flow.send(&tool_ok(seq, json!(output)));
        }
        flow.last().clone()
    };

    assert_eq!(run_with(pad_to_cap)["status"], "completed");
    assert_eq!(
        (
            &stop_entry(&run_with(pad_to_cap + 1))["reason"],
            &stop_entry(&run_with(pad_to_cap + 1))["step"]
        ),
        (&json!("step_failed"), &json!("d"))
    );
}

#[test]
fn marked_tool_output_is_masked_or_stops_the_run() {
    let definition = || workflow(json!([tool_step("load", "records", "/input/args")]));

    let mut marked = Flow::start(&start_of(definition(), json!({"args": {}})));
    let completed = marked.send(&tool_ok(1, json!({"ssn": "078-05-1120", "name": "Ada"})));
    assert_eq!(
        output_of(&completed),
        json!({"ssn": "[REDACTED:/ssn]", "name": "Ada"})
    );
    assert!(
        marked
            .journal
            .iter()
            .all(|entry| !entry.contains("078-05-1120"))
    );

    let mut off_path = Flow::start(&start_of(definition(), json!({"args": {}})));
    let stopped = off_path.send(&tool_ok(1, json!("078-05-1120")));
    assert_eq!(
        entries(&stopped),
        [
            json!({"call_id": "load", "effect": 1, "pointer": "/ssn", "seq": 3, "type": "redaction_failed", "v": 2}),
            json!({"reason": "redaction_failed", "seq": 4, "tool": "records", "type": "run_stopped", "v": 2}),
        ]
    );
    assert!(
        off_path
            .journal
            .iter()
            .all(|entry| !entry.contains("078-05-1120"))
    );
}

#[test]
fn budgets_per_kind_over_three_agent_steps() {
    let agent_steps = json!([
        agent_step("one", "/input/text"),
        agent_step("two", "/input/text"),
        agent_step("three", "/input/text"),
    ]);
    let tool_steps = json!([
        tool_step("one", "lookup", "/input/args"),
        tool_step("two", "lookup", "/input/args"),
        tool_step("three", "lookup", "/input/args"),
    ]);
    let rows = [
        (
            json!({"model_calls": 2}),
            &agent_steps,
            spent(2, 1, 5),
            1,
            json!({"reason": "budget_model_calls"}),
        ),
        (
            json!({"steps": 1}),
            &agent_steps,
            spent(1, 1, 5),
            1,
            json!({"reason": "budget_steps"}),
        ),
        (
            json!({"tokens": 100}),
            &agent_steps,
            spent(1, 1, 100),
            1,
            json!({"reason": "budget_tokens"}),
        ),
        (
            json!({"tool_calls_per_tool": 2}),
            &tool_steps,
            spent(0, 0, 0),
            2,
            json!({"reason": "budget_tool_calls", "tool": "lookup"}),
        ),
    ];
    for (budgets, steps, child_spent, effects_before_cap, stop) in rows {
        let definition = with(workflow(steps.clone()), "budgets", budgets.clone());
        let mut flow = Flow::start(&start_of(definition, json!({"text": "hi", "args": {}})));

        while flow.last()["status"] == "running" {
            let seq = flow.pending_seqs()[0];
            let answer = match flow.pending[&seq]["type"].as_str().unwrap() {
                "child_run" => child_completed(seq, "done", child_spent.clone()),
                _ => tool_ok(seq, json!({})),
            };
            flow.send(&answer);
        }

        let mut stopped = stop_entry(flow.last());
        for envelope in ["seq", "type", "v"] {
            stopped.as_object_mut().unwrap().remove(envelope);
        }
        assert_eq!(stopped, stop, "budgets {budgets}");
        assert_eq!(flow.emitted.len(), effects_before_cap, "budgets {budgets}");
    }
}

#[test]
fn first_agent_step_is_allotted_the_workflow_budget() {
    let definition = with(
        workflow(json!([agent_step("one", "/input/text")])),
        "budgets",
        json!({"model_calls": 2, "steps": 3, "tokens": 100}),
    );

    let flow = Flow::start(&start_of(definition, json!({"text": "hi"})));

    assert_eq!(
        flow.emitted[0]["start"]["lineage"]["budget"],
        json!({"model_calls": 2, "steps": 3, "tokens": 100, "tool_calls_per_tool": 20})
    );
}

#[test]
fn agent_step_waits_for_live_child_budget() {
    let start = |definition: Value| {
        start_of(
            with(definition, "max_concurrency", json!(2)),
            json!({"text": "hi", "args": {}}),
        )
    };
    let second_child = |ok: &Value| {
        let child_run = &ok["effects"][0];
        (
            child_run["step"].clone(),
            child_run["start"]["lineage"]["budget"]["steps"].clone(),
        )
    };

    let mut tool_first = Flow::start(&start(workflow(budget_sharing_fan())));
    assert_eq!(tool_first.pending_seqs(), [1, 3]);
    assert_eq!(
        tool_first.emitted[0]["start"]["lineage"]["budget"]["steps"],
        25
    );
    let held = tool_first.send(&tool_ok(3, json!({})));
    assert_eq!(held["status"], "running");
    assert_eq!(held["effects"], json!([]));
    assert_eq!(entries(&held).len(), 1);
    let released = tool_first.send(&child_completed(1, "a", spent(1, 1, 5)));
    assert_eq!(second_child(&released), (json!("second"), json!(24)));

    let mut child_first = Flow::start(&start(workflow(budget_sharing_fan())));
    let started = child_first.send(&child_completed(1, "a", spent(1, 1, 5)));
    assert_eq!(second_child(&started), (json!("second"), json!(24)));

    let mut budget_spent = Flow::start(&start(collecting(budget_sharing_fan())));
    budget_spent.send(&tool_ok(3, json!({})));
    let stopped = budget_spent.send(&json!({
        "type": "child_result",
        "effect": 1,
        "status": "stopped",
        "code": "budget_steps",
        "spent": spent(1, 25, 5),
    }));
    assert_eq!(stop_entry(&stopped)["reason"], "budget_steps");
    assert_eq!(budget_spent.emitted_of("child_run").len(), 1);
    assert_eq!(budget_spent.emitted_of("tool_call").len(), 1);
}

#[test]
fn agent_step_stops_the_run_when_returned_spend_alone_reaches_the_cap() {
    let definition = with(
        with(
            workflow(json!([parallel(
                "fan",
                json!([
                    agent_step("first", "/input/text"),
                    agent_step("second", "/input/text"),
                    agent_step("third", "/input/text"),
                ])
            )])),
            "max_concurrency",
            json!(2),
        ),
        "budgets",
        json!({"tokens": 100}),
    );
    let mut flow = Flow::start(&start_of(definition, json!({"text": "hi"})));
    assert_eq!(flow.pending_seqs(), [1, 3]);

    let closing = flow.send(&child_completed(1, "a", spent(1, 1, 100)));

    assert_eq!(
        closing["effects"],
        json!([{"run_id": child_run_id(RUN_ID, 3), "seq": 6, "type": "close_child"}])
    );
    let stopped = flow.send(&child_stopped(3, "closed"));
    assert_eq!(stop_entry(&stopped)["reason"], "budget_tokens");
    assert_eq!(flow.emitted_of("child_run").len(), 2);
}

#[test]
fn held_agent_step_keeps_its_concurrency_slot() {
    let lookup = |id: &str| tool_step(id, "lookup", "/input/args");
    let definition = with(
        workflow(json!([parallel(
            "fan",
            json!([
                agent_step("first", "/input/text"),
                lookup("a"),
                lookup("b"),
                agent_step("second", "/input/text"),
                lookup("c"),
                lookup("d"),
            ])
        )])),
        "max_concurrency",
        json!(3),
    );
    let mut flow = Flow::start(&start_of(definition, json!({"text": "hi", "args": {}})));
    assert_eq!(flow.pending_seqs(), [1, 3, 5]);

    let holding = flow.send(&tool_ok(3, json!({})));
    assert_eq!(holding["effects"], json!([]));
    let one_slot_free = flow.send(&tool_ok(5, json!({})));

    let started: Vec<&Value> = one_slot_free["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| &effect["call_id"])
        .collect();
    assert_eq!(started, [&json!("c")]);
}

#[test]
fn tool_step_schema_invalid() {
    let input = json!({"bad": {"q": 5}, "scalar": 3});
    for pointer in ["/input/bad", "/input/scalar", "/input/missing"] {
        let flow = collected(tool_step("look", "lookup", pointer), input.clone());

        assert_eq!(
            output_of(flow.last()),
            json!([{"error": {"code": "invalid_arguments"}}]),
            "{pointer}"
        );
        assert_eq!(flow.emitted, Vec::<Value>::new(), "{pointer}");
    }

    let failing_fast = Flow::start(&start_of(
        workflow(json!([tool_step("look", "lookup", "/input/bad")])),
        input,
    ));
    assert_eq!(
        failing_fast.journaled()[1..],
        [json!({"reason": "step_failed", "seq": 1, "step": "look", "type": "run_stopped", "v": 2})]
    );
    assert_eq!(failing_fast.emitted, Vec::<Value>::new());
}

#[test]
fn blank_agent_step_input_fails_the_step() {
    let flow = collected(agent_step("draft", "/input/text"), json!({"text": "  "}));

    assert_eq!(
        output_of(flow.last()),
        json!([{"error": {"code": "invalid_arguments"}}])
    );
    assert_eq!(flow.emitted, Vec::<Value>::new());
}

#[test]
fn mcp_tool_step_without_grant() {
    let steps = json!([parallel(
        "fan",
        json!([
            tool_step("search", "docs__search", "/input/args"),
            tool_step("find", "lookup", "/input/args"),
        ])
    )]);

    let mut ungranted = Flow::start(&start_of(collecting(steps.clone()), json!({"args": {}})));

    assert_eq!(
        ungranted.journaled()[1],
        json!({"call_id": "search", "seq": 1, "tool": "docs__search", "type": "tool_denied", "v": 2})
    );
    let called: Vec<&Value> = ungranted
        .emitted
        .iter()
        .map(|effect| &effect["tool"])
        .collect();
    assert_eq!(called, [&json!("lookup")]);
    let completed = ungranted.send(&tool_ok(2, json!({})));
    assert_eq!(
        output_of(&completed),
        json!([{"error": {"code": "tool_denied"}}, {"ok": {}}])
    );

    let granted = with(
        collecting(steps),
        "permissions",
        json!({"allow": [{"tool": "docs__search"}, {"tool": "lookup"}], "deny": []}),
    );
    let granted = Flow::start(&start_of(granted, json!({"args": {}})));
    assert_eq!(granted.emitted[0]["tool"], "docs__search");
    assert_eq!(
        (
            &granted.emitted[0]["mcp"]["server"],
            &granted.emitted[0]["mcp"]["tool"]
        ),
        (&json!("docs"), &json!("search"))
    );
}

#[test]
fn mcp_tool_step_effect_carries_the_journaled_at_most_once() {
    let granted = with(
        workflow(json!([tool_step("search", "docs__search", "/input/args")])),
        "permissions",
        json!({"allow": [{"tool": "docs__search"}], "deny": []}),
    );
    let unmarked = start_of(granted, json!({"args": {}}));
    let mut marked = unmarked.clone();
    marked["tools"][2]["at_most_once"] = json!(true);
    let headers = json!({"Mcp-Method": "tools/call", "Mcp-Name": "search"});

    assert_eq!(
        Flow::start(&marked).emitted[0]["mcp"],
        json!({"at_most_once": true, "headers": headers, "server": "docs", "tool": "search"})
    );
    assert_eq!(
        Flow::start(&unmarked).emitted[0]["mcp"],
        json!({"headers": headers, "server": "docs", "tool": "search"})
    );
}

#[test]
fn tool_step_approval() {
    let definition = collecting(json!([for_each(
        "each",
        "/input/bills",
        tool_step("charge", "pay", "/input/args")
    )]));

    let mut flow = Flow::start(&start_of(
        definition,
        json!({"bills": [1, 2], "args": {"amount": 5}}),
    ));

    assert_eq!(
        flow.journaled()[1..3],
        [
            json!({"call_id": "charge[0]", "seq": 1, "tool": "pay", "type": "approval_requested", "v": 2}),
            json!({"effect": 1, "item": [0], "seq": 2, "step": "charge", "type": "step_started", "v": 2}),
        ]
    );
    let requested: Vec<(&Value, &Value)> = flow
        .emitted
        .iter()
        .map(|effect| (&effect["type"], &effect["call_id"]))
        .collect();
    assert_eq!(
        requested,
        [
            (&json!("approval_request"), &json!("charge[0]")),
            (&json!("approval_request"), &json!("charge[1]")),
        ]
    );
    assert_eq!(flow.last()["status"], "suspended");

    let approved = flow.send(&approval(1, true));

    assert_eq!(
        approved["effects"],
        json!([{
            "arguments": {"amount": 5},
            "call_id": "charge[0]",
            "key": "acme/wf1/6",
            "seq": 6,
            "tool": "pay",
            "type": "tool_call",
        }])
    );
    assert_eq!(approved["status"], "running");

    flow.send(&approval(3, false));
    let completed = flow.send(&tool_ok(6, json!("paid")));

    assert_eq!(
        output_of(&completed),
        json!([{"ok": "paid"}, {"error": {"code": "tool_denied"}}])
    );
    assert_eq!(flow.emitted_of("tool_call").len(), 1);
}

fn resumed(flow: &Flow) -> Flow {
    Flow::start(&resume(&flow.journal))
}

fn interrupted(effect: u64) -> Value {
    json!({"type": "tool_interrupted", "effect": effect})
}

fn effect_types(ok: &Value) -> Vec<(u64, &str)> {
    ok["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| {
            (
                effect["seq"].as_u64().unwrap(),
                effect["type"].as_str().unwrap(),
            )
        })
        .collect()
}

#[test]
fn interrupted_tool_step_fails_the_step() {
    let charging = |definition: Value, input: Value| {
        let mut start = start_of(definition, input);
        start["tools"] = json!([
            {"name": "charge", "description": "Charge", "parameters": {"type": "object"}, "at_most_once": true},
        ]);
        Flow::start(&start)
    };

    let live = charging(
        workflow(json!([tool_step("bill", "charge", "/input/args")])),
        json!({"args": {"amount": 5}}),
    );
    assert_eq!(effect_types(live.last()), [(1, "tool_call")]);
    let mut fail_fast = resumed(&live);
    assert_eq!(
        fail_fast.last()["effects"],
        json!([{
            "arguments": {"amount": 5},
            "call_id": "bill",
            "key": "acme/wf1/1",
            "seq": 1,
            "tool": "charge",
            "type": "tool_interrupted",
        }])
    );
    assert_eq!(fail_fast.last()["status"], "running");
    assert_eq!(
        fail_fast.rejected(&tool_ok(1, json!("paid")))["message"],
        "effect: 1 is not an outstanding tool_call effect"
    );
    let stopped = fail_fast.send(&interrupted(1));
    assert_eq!(
        entries(&stopped)[0]["error"]["message"],
        "Tool call interrupted: the run stopped before its result was recorded. This tool runs at most once, so it was not run again and may or may not have taken effect."
    );
    assert_eq!(
        stop_entry(&stopped),
        json!({"reason": "step_failed", "seq": 4, "step": "bill", "type": "run_stopped", "v": 2})
    );

    let two_of_three_open = charging(
        with(
            collecting(json!([for_each(
                "each",
                "/input/bills",
                tool_step("bill", "charge", "/input/args")
            )])),
            "max_concurrency",
            json!(2),
        ),
        json!({"bills": [1, 2, 3], "args": {}}),
    );
    let mut collect = resumed(&two_of_three_open);
    assert_eq!(
        effect_types(collect.last()),
        [(1, "tool_interrupted"), (3, "tool_interrupted")]
    );
    let third_item = collect.send(&interrupted(1));
    assert_eq!(effect_types(&third_item), [(6, "tool_call")]);
    assert_eq!(
        collect.rejected(&interrupted(6))["message"],
        "effect: 6 is not an outstanding tool_interrupted effect"
    );
    collect.send(&tool_ok(6, json!("paid")));
    assert_eq!(collect.last()["status"], "running");
    assert_eq!(
        output_of(&collect.send(&interrupted(3))),
        json!([
            {"error": {"code": "tool_error"}},
            {"error": {"code": "tool_error"}},
            {"ok": "paid"},
        ])
    );
}

#[test]
fn approved_tool_step_is_interrupted_only_when_its_start_is_journaled() {
    let mut start = start_of(
        workflow(json!([tool_step("bill", "charge", "/input/args")])),
        json!({"args": {"amount": 5}}),
    );
    start["tools"] = json!([{
        "name": "charge",
        "description": "Charge",
        "parameters": {"type": "object"},
        "requires_approval": true,
        "at_most_once": true,
    }]);
    let mut live = Flow::start(&start);
    live.send(&approval(1, true));
    let journaled = live.journaled();
    let types: Vec<&Value> = journaled[1..].iter().map(|entry| &entry["type"]).collect();
    assert_eq!(
        types,
        [
            "approval_requested",
            "step_started",
            "approval_decided",
            "tool_called"
        ]
    );

    let pending = Flow::start(&resume(&live.journal[..3]));
    let decided = Flow::start(&resume(&live.journal[..4]));
    let called = Flow::start(&resume(&live.journal));

    assert_eq!(effect_types(pending.last()), [(1, "approval_request")]);
    assert_eq!(pending.last()["status"], "suspended");
    assert_eq!(effect_types(decided.last()), [(4, "tool_call")]);
    assert_eq!(effect_types(called.last()), [(4, "tool_interrupted")]);
}

#[test]
fn close_closes_the_live_child_step() {
    let mut flow = Flow::start(&start_of(
        workflow(json!([agent_step("draft", "/input/text")])),
        json!({"text": "hi"}),
    ));

    let closing = flow.send(&json!({"type": "close"}));

    assert_eq!(
        closing["effects"],
        json!([{"run_id": child_run_id(RUN_ID, 1), "seq": 4, "type": "close_child"}])
    );
    let stopped = flow.send(&child_stopped(1, "closed"));
    assert_eq!(
        stop_entry(&stopped),
        json!({"reason": "closed", "seq": 6, "type": "run_stopped", "v": 2})
    );
    assert_eq!(
        flow.rejected(&json!({"type": "close"}))["kind"],
        "unexpected_input"
    );
}

#[test]
fn secrets_stay_out_of_the_journal_and_the_output() {
    let start = with(
        start_of(
            workflow(json!([tool_step("find", "lookup", "/input/args")])),
            json!({"args": {"q": SECRET}}),
        ),
        "session",
        json!({"secrets": {"user": {"token": SECRET}}}),
    );
    let mut flow = Flow::start(&start);
    assert_eq!(
        flow.emitted[0]["arguments"],
        json!({"q": "[REDACTED:token]"})
    );

    let completed = flow.send(&tool_ok(1, json!({"echo": SECRET})));

    assert_eq!(output_of(&completed), json!({"echo": "[REDACTED:token]"}));
    assert!(flow.journal.iter().all(|entry| !entry.contains(SECRET)));
}

#[test]
fn replay_every_prefix() {
    let completing = workflow(json!([
        {
            "kind": "branch",
            "id": "route",
            "cases": [{"when": {"type": "object"}, "at": "/input", "steps": [tool_step("pick", "lookup", "/input/args")]}],
            "default": [],
        },
        parallel(
            "fan",
            json!([agent_step("draft", "/input/text"), tool_step("find", "lookup", "/input/args")])
        ),
        for_each("each", "/input/items", tool_step("work", "lookup", "/input/args")),
    ]));
    let input = json!({"text": "hi", "args": {}, "items": [1, 2]});
    let mut completed = Flow::start(&start_of(completing, input.clone()));
    completed.answer_in_order(&mut first);
    assert_eq!(completed.last()["status"], "completed");
    assert_every_prefix_resumes_to_the_same_journal(&completed);

    let failing = workflow(json!([parallel(
        "fan",
        json!([
            agent_step("draft", "/input/text"),
            tool_step("find", "lookup", "/input/args")
        ])
    )]));
    let mut stopped = Flow::start(&start_of(failing, input));
    stopped.send(&tool_failed(3));
    stopped.send(&child_stopped(1, "closed"));
    assert_eq!(stopped.last()["status"], "stopped");
    assert_every_prefix_resumes_to_the_same_journal(&stopped);

    let holding = with(workflow(budget_sharing_fan()), "max_concurrency", json!(2));
    let mut held = Flow::start(&start_of(holding, json!({"text": "hi", "args": {}})));
    held.send(&tool_ok(3, json!({})));
    held.answer_in_order(&mut first);
    assert_eq!(held.last()["status"], "completed");
    assert_every_prefix_resumes_to_the_same_journal(&held);
}

#[test]
fn resuming_a_closing_workflow_re_emits_the_child_and_its_close() {
    let definition = workflow(json!([parallel(
        "fan",
        json!([
            agent_step("draft", "/input/text"),
            tool_step("find", "lookup", "/input/args")
        ])
    )]));
    let mut flow = Flow::start(&start_of(definition, json!({"text": "hi", "args": {}})));
    flow.send(&tool_failed(3));

    let resumed = handle(&mut Run::new(), &resume(&flow.journal));

    let re_emitted: Vec<(&Value, &Value)> = resumed["ok"]["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| (&effect["type"], &effect["seq"]))
        .collect();
    assert_eq!(
        re_emitted,
        [
            (&json!("child_run"), &json!(1)),
            (&json!("close_child"), &json!(6))
        ]
    );
}

#[test]
fn workflow_needs_v2() {
    let start = with(
        start_of(
            workflow(json!([tool_step("find", "lookup", "/input")])),
            json!({}),
        ),
        "v",
        json!(1),
    );

    let error = handle(&mut Run::new(), &start)["error"].clone();

    assert_eq!(
        error,
        json!({"kind": "invalid_input", "message": "workflow: requires \"v\":2"})
    );
}
