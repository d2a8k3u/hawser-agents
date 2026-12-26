use std::collections::BTreeMap;
use std::fs;
use std::time::Duration;

use hawser_agents_core::Run;
use hawser_agents_core::redact::Secrets;
use serde_json::{Map, Value, json};

use crate::conformance_dir;
use crate::driver::{ToolCall, ToolOutcome, drive};
use crate::scenario::{
    COMPLETED, Expectation, JOURNAL_VERSION_1, JOURNAL_VERSION_2, ModelEntry, Scenario, Suite,
};
use crate::tools::records;

pub const START_P99_US: &str = "start_p99_us";
pub const HISTORY_REQUEST_P99_MS: &str = "history_request_p99_ms";
pub const STEP_P99_US: &str = "step_p99_us";
pub const OPENAI_HISTORY_REQUEST_P99_MS: &str = "openai_history_request_p99_ms";
pub const ANTHROPIC_HISTORY_REQUEST_P99_MS: &str = "anthropic_history_request_p99_ms";
pub const GOVERNED_START_P99_US: &str = "governed_start_p99_us";
pub const GOVERNED_TOOL_RESULT_P99_US: &str = "governed_tool_result_p99_us";
pub const GOVERNED_STEP_P99_US: &str = "governed_step_p99_us";
pub const GOVERNED_HISTORY_REQUEST_P99_MS: &str = "governed_history_request_p99_ms";
pub const CHILD_START_P99_US: &str = "child_start_p99_us";
pub const TREE_TOOL_RESULT_P99_US: &str = "tree_tool_result_p99_us";
pub const TREE_HISTORY_REQUEST_P99_MS: &str = "tree_history_request_p99_ms";
pub const TREE_STEP_P99_US: &str = "tree_step_p99_us";
pub const WORKFLOW_STEP_P99_US: &str = "workflow_step_p99_us";
pub const REDACT_LARGE_PAYLOAD_P99_US: &str = "redact_64kib_p99_us";
pub const REDACT_HEX_PAYLOAD_P99_US: &str = "redact_64kib_hex_p99_us";
pub const LARGE_REDACTION_PAYLOAD_BYTES: usize = 64 * 1024;
pub const YAML_BOMB_PARSE_P99_MS: &str = "yaml_bomb_parse_p99_ms";
pub const OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS: &str = "openai_responses_history_request_p99_ms";
pub const STREAM_BATCH_64KIB_P99_US: &str = "stream_batch_64kib_p99_us";
pub const STREAM_BATCH_1EVENT_P99_US: &str = "stream_batch_1event_p99_us";
pub const STREAM_BATCH_BYTES: usize = 64 * 1024;
pub const STREAM_BATCH_FIXTURE: &str = "stream-batch-responses.json";
pub const GOVERNED_START_FIXTURE: &str = "governed-start.json";
pub const GOVERNED_MODEL_RESULT_FIXTURE: &str = "governed-model-result.json";
pub const GOVERNED_TOOL_RESULT_FIXTURE: &str = "governed-tool-result.json";
pub const TREE_START_FIXTURE: &str = "tree-start.json";
pub const TREE_MODEL_RESULT_FIXTURE: &str = "tree-model-result.json";
pub const TREE_TOOL_RESULT_FIXTURE: &str = "tree-tool-result.json";
pub const CHILD_PARENT_FIXTURE: &str = "child-parent-start.json";
pub const CHILD_DELEGATE_FIXTURE: &str = "child-delegate.json";
pub const CHILD_RESULT_FIXTURE: &str = "child-result.json";
pub const BUDGET_SCALE_VAR: &str = "HAWSER_AGENTS_BUDGET_SCALE";
pub(crate) const BENCH_DIR: &str = "bench";

const BUDGETS_FIXTURE: &str = "budgets.json";
const DEFAULT_BUDGET_SCALE: f64 = 1.0;
const REDACTION_SECRET_COUNT: usize = 100;
const REDACTION_SECRET_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
const REDACTION_LCG_MULTIPLIER: u64 = 6_364_136_223_846_793_005;
const REDACTION_LCG_INCREMENT: u64 = 1_442_695_040_888_963_407;
const REDACTION_LCG_LOW_BITS: u32 = 33;
const RANDOM_SECRET_BYTES: usize = 32;
const RANDOM_SECRET_ALPHABET: &[u8] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
const HEX_DIGITS: &[u8] = b"0123456789abcdef";
const REDACTION_FILLER: &str =
    "The quarterly report lists revenue, costs and risks for each desk. ";
const YAML_LAUGH_LEVELS: usize = 9;
const YAML_LAUGHS_PER_LEVEL: usize = 10;
const YAML_BIG_ANCHOR_BYTES: usize = 512 * 1024;
const YAML_BIG_ANCHOR_ALIASES: usize = 1_000;
const YAML_MAX_TEXT_BYTES: usize = 1024 * 1024;
const YAML_FLOW_ITEM: &str = "a,";
const YAML_NODE_REFUSAL: &str = "exceeds 100000 expanded nodes";
const YAML_SCALAR_BYTES_REFUSAL: &str = "b[0]: exceeds 1048576 expanded scalar bytes";

struct Budgets {
    call: Duration,
    history_request: Duration,
    step: Duration,
    governed_start: Duration,
    child_start: Duration,
    workflow_step: Duration,
    redact_large_payload: Duration,
    yaml_bomb_parse: Duration,
    stream_batch: Duration,
}

impl Budgets {
    fn load() -> Self {
        let budgets = bench_fixture_json(BUDGETS_FIXTURE);
        let budget = |name: &str| {
            budgets[name]
                .as_u64()
                .filter(|budget| *budget > 0)
                .unwrap_or_else(|| panic!("{BUDGETS_FIXTURE}: {name} must be a positive integer"))
        };
        Self {
            call: Duration::from_micros(budget("call_us")),
            history_request: Duration::from_millis(budget("history_request_ms")),
            step: Duration::from_micros(budget("step_us")),
            governed_start: Duration::from_micros(budget("governed_start_us")),
            child_start: Duration::from_micros(budget("child_start_us")),
            workflow_step: Duration::from_micros(budget("workflow_step_us")),
            redact_large_payload: Duration::from_micros(budget("redact_64kib_us")),
            yaml_bomb_parse: Duration::from_millis(budget("yaml_bomb_parse_ms")),
            stream_batch: Duration::from_micros(budget("stream_batch_64kib_us")),
        }
    }
}

const FAN_OUT_TOOL_CALLS: usize = 64;
const FIRST_MODEL_CALL_EFFECT: u64 = 1;
const OPENAI_BENCH_MODEL: &str = "gpt-5.5";
const ANTHROPIC_BENCH_MODEL: &str = "claude-sonnet-4-5";
const ANTHROPIC_BENCH_CONTEXT_WINDOW: u64 = 1_000_000;
const RESPONSES_BENCH_MODEL: &str = "gpt-6.2-sol";
const BENCH_CREATED_AT_S: u64 = 1_765_362_000;
const RESPONSES_REASONING_BYTES: usize = 4_096;
const RESPONSES_REASONING_PREFIX: &str = "gAAAAAB";
const RESPONSES_REASONING_FILLER: &str = "benchReasoningCiphertext0123456789";
const RESPONSES_REASONING_TOKENS: u64 = 512;
const STREAM_RUN_ID: &str = "stream-batch";
const STREAM_BATCH_EVENTS: usize = 256;
const STREAM_CALLS: usize = 4;
const STREAM_MESSAGE_ID: &str = "msg_bench_stream";
const STREAM_TEXT_SECRET: &str = "bench-canary-stream-text-7d41c9e2";
const STREAM_CALL_SECRET: &str = "bench-canary-stream-call-7d41c9e2";
const STREAM_SECRET_CALL: usize = 2;
const SSE_TEXT_DELTA: &str = "response.output_text.delta";
const SSE_ITEM_ADDED: &str = "response.output_item.added";
const SSE_ITEM_DONE: &str = "response.output_item.done";
const SSE_ARGUMENTS_DELTA: &str = "response.function_call_arguments.delta";
const SSE_ARGUMENTS_DONE: &str = "response.function_call_arguments.done";
const TEXT_REPEATS_IN_BATCH: usize = 2;
const FAN_OUT_MAX_OUTPUT_TOKENS: u64 = 8_192;
const FAN_OUT_REPLY_INPUT_TOKENS: u64 = 60;
const FAN_OUT_REPLY_OUTPUT_TOKENS: u64 = 1_344;
const RESUME_TOOL_OUTPUT_MIN_BYTES: usize = 32_768;
const HTTP_OK: u16 = 200;
const START_TOOLS: usize = 3;
const GOVERNED_RUN_ID: &str = "governed-start";
const BENCH_TENANT: &str = "bench";
const GOVERNED_RULES: usize = 50;
const GOVERNED_ALLOW_RULES: usize = 40;
const GOVERNED_SECRETS: usize = 100;
const GOVERNED_SECRET_SUFFIX: &str = "7d41c9e2";
const ALLOWED: &str = "allowed";
const BLOCKED: &str = "blocked";
const TOOL_RESULT_CALLS: usize = 1;
const STEP_TOOL_CALLS: usize = 10;
const TOOL_RESULT_BYTES: usize = 4_096;
const TOOL_RESULT_PROSE: &str =
    "The desk will begin the quarterly review before costs are reported. ";
const TREE_RUN_ID: &str = "tree-start";
const TREE_DEPTH: usize = 4;
const TREE_TOP: &str = "a1";
const HUB: &str = "hub";
const CHILD_LEAVES: usize = 20;
const CHILD_PARENT_RUN_ID: &str = "child-start";
const CHILD_OUTPUT: &str = "The numbers sum to 42.";
const CHILD_TOKENS: u64 = 64;
const WORKFLOW_RUN_ID: &str = "workflow-step";
const WORKFLOW_STEPS: usize = 50;
const P99_PERCENT: usize = 99;
const PERCENT: usize = 100;

pub struct Latencies {
    pub start: Duration,
    pub history_request: Duration,
    pub history_request_decode: Duration,
    pub step: Duration,
    pub resume32: Duration,
    pub resume64: Duration,
    pub openai_history_request: Duration,
    pub anthropic_history_request: Duration,
    pub openai_responses_history_request: Duration,
    pub governed_start: Duration,
    pub governed_tool_result: Duration,
    pub governed_step: Duration,
    pub governed_history_request: Duration,
    pub child_start: Duration,
    pub tree_tool_result: Duration,
    pub tree_history_request: Duration,
    pub tree_step: Duration,
    pub workflow_step: Duration,
    pub redact_large_payload: Duration,
    pub redact_hex_payload: Duration,
    pub yaml_bomb_parse: Duration,
    pub stream_batch_64kib: Duration,
    pub stream_batch_1event: Duration,
}

pub struct YamlBomb {
    pub case: &'static str,
    pub text: String,
    pub refusal: &'static str,
}

pub fn yaml_bombs() -> [YamlBomb; 5] {
    let bomb = |case, text, refusal| YamlBomb {
        case,
        text,
        refusal,
    };
    [
        bomb("billion laughs", billion_laughs(), YAML_NODE_REFUSAL),
        bomb(
            "big anchor many aliases",
            big_anchor_many_aliases(),
            YAML_SCALAR_BYTES_REFUSAL,
        ),
        bomb(
            "root flow sequence",
            flow_sequence_filling(""),
            YAML_NODE_REFUSAL,
        ),
        bomb(
            "flow sequence as block sequence entry",
            flow_sequence_filling("- "),
            YAML_NODE_REFUSAL,
        ),
        bomb(
            "flow sequence on the line after its key",
            flow_sequence_filling("k:\n  "),
            YAML_NODE_REFUSAL,
        ),
    ]
}

fn flow_sequence_filling(prefix: &str) -> String {
    let items = (YAML_MAX_TEXT_BYTES - prefix.len() - "[a]".len()) / YAML_FLOW_ITEM.len();
    format!("{prefix}[{}a]", YAML_FLOW_ITEM.repeat(items))
}

fn yaml_aliases_of(anchor: &str, count: usize) -> String {
    vec![format!("*{anchor}"); count].join(", ")
}

fn billion_laughs() -> String {
    let mut text = String::from("l0: &l0 lol\n");
    for level in 1..=YAML_LAUGH_LEVELS {
        let aliases = yaml_aliases_of(&format!("l{}", level - 1), YAML_LAUGHS_PER_LEVEL);
        text.push_str(&format!("l{level}: &l{level} [{aliases}]\n"));
    }
    text
}

fn big_anchor_many_aliases() -> String {
    let anchor = "x".repeat(YAML_BIG_ANCHOR_BYTES);
    format!(
        "a: &a {anchor}\nb: [{}]\n",
        yaml_aliases_of("a", YAML_BIG_ANCHOR_ALIASES)
    )
}

pub struct LargeRedaction {
    pub matcher: Secrets,
    pub payload: String,
    pub marker: String,
}

struct Lcg(u64);

impl Lcg {
    fn advance(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(REDACTION_LCG_MULTIPLIER)
            .wrapping_add(REDACTION_LCG_INCREMENT);
        self.0
    }

    fn pick(&mut self, characters: &[u8]) -> char {
        let random = usize::try_from(self.advance() >> REDACTION_LCG_LOW_BITS)
            .expect("the high bits of the state fit in usize");
        char::from(characters[random % characters.len()])
    }
}

pub fn large_redaction() -> LargeRedaction {
    let mut random = Lcg(REDACTION_SECRET_SEED);
    let secrets = named_secrets(|index| format!("sk-{:016x}-{index:03}", random.advance()));
    let written_secret = secrets[0].1.clone();
    redaction_of(secrets, &written_secret, REDACTION_FILLER.chars().cycle())
}

pub fn large_hex_redaction() -> LargeRedaction {
    let mut random = Lcg(REDACTION_SECRET_SEED);
    let secrets = named_secrets(|_| {
        (0..RANDOM_SECRET_BYTES)
            .map(|_| random.pick(RANDOM_SECRET_ALPHABET))
            .collect()
    });
    let hex_secret: String = secrets[0]
        .1
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let hex_filler = std::iter::repeat_with(|| random.pick(HEX_DIGITS));
    redaction_of(secrets, &hex_secret, hex_filler)
}

fn named_secrets(mut secret: impl FnMut(usize) -> String) -> Vec<(String, String)> {
    (0..REDACTION_SECRET_COUNT)
        .map(|index| (format!("key{index}"), secret(index)))
        .collect()
}

fn redaction_of(
    secrets: Vec<(String, String)>,
    first_secret_text: &str,
    filler: impl Iterator<Item = char>,
) -> LargeRedaction {
    let marker = format!("[REDACTED:{}]", secrets[0].0);
    let mut payload: String = filler
        .take(LARGE_REDACTION_PAYLOAD_BYTES - first_secret_text.len())
        .collect();
    payload.insert_str(LARGE_REDACTION_PAYLOAD_BYTES / 2, first_secret_text);
    LargeRedaction {
        matcher: Secrets::new(secrets),
        payload,
        marker,
    }
}

pub struct HistorySetup {
    start: Vec<u8>,
    model_result: Vec<u8>,
    tool_results: Vec<Vec<u8>>,
}

#[derive(Clone, Copy, Debug)]
pub enum ProviderCodec {
    OpenAi,
    Anthropic,
    OpenAiResponses,
}

impl ProviderCodec {
    pub const ALL: [ProviderCodec; 3] = [
        ProviderCodec::OpenAi,
        ProviderCodec::Anthropic,
        ProviderCodec::OpenAiResponses,
    ];

    pub fn fixture_name(self) -> &'static str {
        match self {
            ProviderCodec::OpenAi => "history-request-openai.json",
            ProviderCodec::Anthropic => "history-request-anthropic.json",
            ProviderCodec::OpenAiResponses => "history-request-openai-responses.json",
        }
    }

    pub(crate) fn fixture(self) -> Value {
        let mut start = bench_fixture_json("history-start.json");
        let budgets = json!({"tool_calls_per_tool": FAN_OUT_TOOL_CALLS});
        let (model, runtime, reply_body) = match self {
            ProviderCodec::OpenAi => (
                OPENAI_BENCH_MODEL,
                json!({"budgets": budgets}),
                openai_fan_out_reply(),
            ),
            ProviderCodec::Anthropic => (
                ANTHROPIC_BENCH_MODEL,
                json!({
                    "budgets": budgets,
                    "models": {ANTHROPIC_BENCH_MODEL: {
                        "context_window": ANTHROPIC_BENCH_CONTEXT_WINDOW,
                        "max_output_tokens": FAN_OUT_MAX_OUTPUT_TOKENS,
                    }},
                }),
                anthropic_fan_out_reply(),
            ),
            ProviderCodec::OpenAiResponses => (
                RESPONSES_BENCH_MODEL,
                json!({"budgets": budgets}),
                responses_fan_out_reply(),
            ),
        };
        start["run_id"] = json!(self.fixture_name().trim_end_matches(".json"));
        start["agent"]["model"] = json!(model);
        start["agent"]["runtime"] = runtime;
        json!({
            "start": start,
            "reply": {"status": 200, "headers": {}, "body": reply_body.to_string()},
        })
    }
}

impl HistorySetup {
    pub fn load() -> HistorySetup {
        HistorySetup::fan_out(
            bench_fixture("history-start.json"),
            encode(&fan_out_model_result()),
        )
    }

    pub fn load_provider(codec: ProviderCodec) -> HistorySetup {
        let fixture = bench_fixture_json(codec.fixture_name());
        let model_result = json!({
            "type": "model_result",
            "effect": FIRST_MODEL_CALL_EFFECT,
            "http": fixture["reply"],
            "now_ms": 0,
            "random": 0,
        });
        HistorySetup::fan_out(encode(&fixture["start"]), encode(&model_result))
    }

    pub fn load_governed() -> HistorySetup {
        HistorySetup::granted_fan_out(governed_start())
    }

    pub fn load_tree() -> HistorySetup {
        HistorySetup::granted_fan_out(tree_start())
    }

    fn granted_fan_out(mut start: Value) -> HistorySetup {
        start["agent"]["runtime"] = json!({"budgets": {"tool_calls_per_tool": FAN_OUT_TOOL_CALLS}});
        let model_result =
            http_model_result(&openai_tool_calls_reply(&granted_calls(FAN_OUT_TOOL_CALLS)));
        HistorySetup::fan_out(encode(&start), encode(&model_result))
    }

    fn fan_out(start: Vec<u8>, model_result: Vec<u8>) -> HistorySetup {
        let tool_output = bench_fixture_json("history-tool-output.json");
        let mut probe = Run::new();
        submit_ok(&mut probe, &start);
        let fanned_out: Value = serde_json::from_str(&submit_ok(&mut probe, &model_result))
            .expect("the core emits a JSON doc");
        let tool_results: Vec<Vec<u8>> = fanned_out["ok"]["effects"]
            .as_array()
            .expect("an ok doc has an effects array")
            .iter()
            .map(|effect| {
                encode(
                    &json!({"type": "tool_result", "effect": effect["seq"], "output": tool_output}),
                )
            })
            .collect();
        assert_eq!(
            tool_results.len(),
            FAN_OUT_TOOL_CALLS,
            "history model_result must fan out to {FAN_OUT_TOOL_CALLS} tool calls"
        );
        HistorySetup {
            start,
            model_result,
            tool_results,
        }
    }

    pub fn ready_run(&self) -> Run {
        let (_last, before_last) = self
            .tool_results
            .split_last()
            .expect("HistorySetup holds every tool result");
        let mut run = Run::new();
        submit_ok(&mut run, &self.start);
        submit_ok(&mut run, &self.model_result);
        for tool_result in before_last {
            submit_ok(&mut run, tool_result);
        }
        run
    }

    pub fn last_tool_result(&self) -> &[u8] {
        self.tool_results
            .last()
            .expect("HistorySetup holds every tool result")
    }
}

pub struct NextInput {
    pub setup: Vec<Vec<u8>>,
    pub input: Vec<u8>,
}

pub fn child_start() -> NextInput {
    let mut probe = Run::new();
    submit_ok(&mut probe, &encode(&child_parent()));
    let mut child_start = delegated_child_run(&mut probe)["start"].clone();
    child_start["session"] = bench_session();
    NextInput {
        setup: Vec::new(),
        input: encode(&child_start),
    }
}

fn delegated_child_run(parent: &mut Run) -> Value {
    let delegated: Value = serde_json::from_str(&submit_ok(parent, &encode(&child_delegate())))
        .expect("the core emits a JSON doc");
    let child_run = delegated["ok"]["effects"][0].clone();
    assert!(
        child_run["start"].is_object(),
        "the parent must start the hub through a child_run effect: {delegated}"
    );
    child_run
}

fn child_result() -> Value {
    let mut probe = Run::new();
    submit_ok(&mut probe, &encode(&child_parent()));
    let child_run = delegated_child_run(&mut probe);
    json!({
        "type": "child_result",
        "effect": child_run["seq"],
        "status": COMPLETED,
        "output": CHILD_OUTPUT,
        "spent": {"model_calls": 1, "steps": 1, "tokens": CHILD_TOKENS, "tools": {}},
    })
}

fn child_delegate() -> Value {
    json!({
        "type": "model_result",
        "effect": FIRST_MODEL_CALL_EFFECT,
        "response": {"content": [{
            "type": "tool_call",
            "id": "call_hub",
            "name": as_tool_name(HUB),
            "arguments": {"input": "Sum the numbers."},
        }]},
    })
}

fn child_parent() -> Value {
    let leaves: Vec<String> = (1..=CHILD_LEAVES)
        .map(|leaf| format!("leaf{leaf:02}"))
        .collect();
    let mut agents: Map<String, Value> = leaves
        .iter()
        .map(|leaf| (leaf.clone(), composed_agent(leaf, None)))
        .collect();
    let mut hub = composed_agent(HUB, None);
    hub["as_tools"] = leaves.iter().map(|leaf| as_tool(leaf)).collect();
    hub["permissions"] = allowing(leaves.iter().map(|leaf| as_tool_name(leaf)));
    agents.insert(HUB.to_owned(), hub);
    json!({
        "type": "start",
        "v": JOURNAL_VERSION_2,
        "run_id": CHILD_PARENT_RUN_ID,
        "tenant": BENCH_TENANT,
        "input": "Ask the hub.",
        "agent": {
            "name": "lead",
            "model": OPENAI_BENCH_MODEL,
            "instructions": "Delegate to the hub.",
            "tools": [],
            "runtime": {},
            "as_tools": [as_tool(HUB)],
            "permissions": allowing([as_tool_name(HUB)]),
        },
        "agents": agents,
        "session": bench_session(),
    })
}

pub fn tree_tool_result() -> NextInput {
    let [start, model_result, tool_result] = tree_tool_result_docs().map(|doc| encode(&doc));
    NextInput {
        setup: vec![start, model_result],
        input: tool_result,
    }
}

fn tree_tool_result_docs() -> [Value; 3] {
    let start = tree_start();
    let model_result =
        http_model_result(&openai_tool_calls_reply(&granted_calls(TOOL_RESULT_CALLS)));
    let mut probe = Run::new();
    submit_ok(&mut probe, &encode(&start));
    let called: Value = serde_json::from_str(&submit_ok(&mut probe, &encode(&model_result)))
        .expect("the core emits a JSON doc");
    let tool_result = json!({
        "type": "tool_result",
        "effect": called["ok"]["effects"][0]["seq"],
        "output": tool_result_prose(),
    });
    [start, model_result, tool_result]
}

pub(crate) fn tree_fixtures() -> [(&'static str, Value); 6] {
    let [start, model_result, tool_result] = tree_tool_result_docs();
    [
        (TREE_START_FIXTURE, start),
        (TREE_MODEL_RESULT_FIXTURE, model_result),
        (TREE_TOOL_RESULT_FIXTURE, tool_result),
        (CHILD_PARENT_FIXTURE, child_parent()),
        (CHILD_DELEGATE_FIXTURE, child_delegate()),
        (CHILD_RESULT_FIXTURE, child_result()),
    ]
}

pub fn tree_step() -> NextInput {
    NextInput {
        setup: vec![encode(&tree_start())],
        input: governed_step_model_result(),
    }
}

pub fn workflow_step() -> NextInput {
    let steps: Vec<Value> = (0..WORKFLOW_STEPS)
        .map(|step| {
            let input = match step {
                0 => "/input/args".to_owned(),
                _ => format!("/steps/{}", workflow_step_id(step - 1)),
            };
            json!({"kind": "tool", "id": workflow_step_id(step), "tool": "echo", "input": input})
        })
        .collect();
    let echoed = json!({"text": tool_result_prose()});
    let start = json!({
        "type": "start",
        "v": JOURNAL_VERSION_2,
        "run_id": WORKFLOW_RUN_ID,
        "tenant": BENCH_TENANT,
        "input": {"args": echoed},
        "workflow": {
            "name": "chain",
            "steps": steps,
            "budgets": {"tool_calls_per_tool": WORKFLOW_STEPS},
        },
        "agents": tree_chain(),
        "tools": start_tools(),
        "session": bench_session(),
    });
    let mut probe = Run::new();
    let mut setup = vec![encode(&start)];
    let mut doc: Value =
        serde_json::from_str(&submit_ok(&mut probe, &setup[0])).expect("the core emits a JSON doc");
    loop {
        let tool_result = encode(&json!({
            "type": "tool_result",
            "effect": doc["ok"]["effects"][0]["seq"],
            "output": echoed,
        }));
        if setup.len() == WORKFLOW_STEPS - 1 {
            return NextInput {
                setup,
                input: tool_result,
            };
        }
        doc = serde_json::from_str(&submit_ok(&mut probe, &tool_result))
            .expect("the core emits a JSON doc");
        setup.push(tool_result);
    }
}

fn workflow_step_id(step: usize) -> String {
    format!("s{step:02}")
}

fn tree_start() -> Value {
    let mut start = governed_start();
    start["v"] = json!(JOURNAL_VERSION_2);
    start["run_id"] = json!(TREE_RUN_ID);
    start["agent"]["as_tools"] = json!([as_tool(TREE_TOP)]);
    start["agent"]["permissions"]["allow"]
        .as_array_mut()
        .expect("the governed start has allow rules")
        .push(json!({"tool": as_tool_name(TREE_TOP)}));
    start["agents"] = tree_chain();
    start
}

fn tree_chain() -> Value {
    let names: Vec<String> = (1..=TREE_DEPTH).map(|depth| format!("a{depth}")).collect();
    let agents: Map<String, Value> = names
        .iter()
        .enumerate()
        .map(|(index, name)| {
            (
                name.clone(),
                composed_agent(name, names.get(index + 1).map(String::as_str)),
            )
        })
        .collect();
    Value::Object(agents)
}

fn composed_agent(name: &str, delegate_to: Option<&str>) -> Value {
    let mut agent = json!({
        "name": name,
        "model": OPENAI_BENCH_MODEL,
        "instructions": "Answer briefly.",
        "tools": start_tools(),
        "runtime": {},
    });
    if let Some(next) = delegate_to {
        agent["as_tools"] = json!([as_tool(next)]);
        agent["permissions"] = allowing([as_tool_name(next)]);
    }
    agent
}

fn as_tool(agent: &str) -> Value {
    json!({
        "agent": agent,
        "name": as_tool_name(agent),
        "description": format!("Delegate one question to {agent}"),
        "parameters": {
            "type": "object",
            "properties": {"input": {"type": "string"}},
            "required": ["input"],
            "additionalProperties": false,
        },
    })
}

fn as_tool_name(agent: &str) -> String {
    format!("ask_{agent}")
}

fn allowing(tools: impl IntoIterator<Item = String>) -> Value {
    let allow: Vec<Value> = tools
        .into_iter()
        .map(|tool| json!({"tool": tool}))
        .collect();
    json!({"allow": allow, "deny": []})
}

fn start_tools() -> Value {
    bench_fixture_json("start.json")["agent"]["tools"].clone()
}

pub(crate) fn governed_fixtures() -> [(&'static str, Value); 3] {
    let start = governed_start();
    let model_result =
        http_model_result(&openai_tool_calls_reply(&granted_calls(TOOL_RESULT_CALLS)));
    let mut probe = Run::new();
    submit_ok(&mut probe, &encode(&start));
    let called: Value = serde_json::from_str(&submit_ok(&mut probe, &encode(&model_result)))
        .expect("the core emits a JSON doc");
    let tool_result = json!({
        "type": "tool_result",
        "effect": called["ok"]["effects"][0]["seq"],
        "output": tool_result_prose(),
    });
    [
        (GOVERNED_START_FIXTURE, start),
        (GOVERNED_MODEL_RESULT_FIXTURE, model_result),
        (GOVERNED_TOOL_RESULT_FIXTURE, tool_result),
    ]
}

pub fn governed_step_model_result() -> Vec<u8> {
    encode(&http_model_result(&openai_tool_calls_reply(
        &granted_calls(STEP_TOOL_CALLS),
    )))
}

fn governed_start() -> Value {
    let mut start = bench_fixture_json("start.json");
    start["v"] = json!(JOURNAL_VERSION_1);
    start["run_id"] = json!(GOVERNED_RUN_ID);
    start["tenant"] = json!(BENCH_TENANT);
    start["agent"]["model"] = json!(OPENAI_BENCH_MODEL);
    start["agent"]["runtime"] = json!({});
    start["agent"]["permissions"] = json!({
        "allow": (0..GOVERNED_ALLOW_RULES).map(|index| RuleSubject::of(index, ALLOWED).rule()).collect::<Vec<_>>(),
        "deny": (GOVERNED_ALLOW_RULES..GOVERNED_RULES).map(|index| RuleSubject::of(index, BLOCKED).rule()).collect::<Vec<_>>(),
    });
    start["session"] = bench_session();
    start
}

fn bench_session() -> Value {
    let secrets: Map<String, Value> = (0..GOVERNED_SECRETS)
        .map(|index| {
            (
                format!("bench_secret_{index:03}"),
                json!(format!("bench-canary-{index:03}-{GOVERNED_SECRET_SUFFIX}")),
            )
        })
        .collect();
    json!({"secrets": {"user": secrets}})
}

fn tool_result_prose() -> String {
    TOOL_RESULT_PROSE
        .chars()
        .cycle()
        .take(TOOL_RESULT_BYTES)
        .collect()
}

struct RuleSubject {
    tool: &'static str,
    parameter: &'static str,
    value: Value,
    arguments: Value,
}

impl RuleSubject {
    fn of(index: usize, verdict: &str) -> RuleSubject {
        let text = format!("{verdict}-{index}");
        match index % START_TOOLS {
            0 => RuleSubject {
                tool: "add",
                parameter: "a",
                value: json!(index),
                arguments: json!({"a": index, "b": index}),
            },
            1 => RuleSubject {
                tool: "echo",
                parameter: "text",
                value: json!(text),
                arguments: json!({"text": text}),
            },
            _ => RuleSubject {
                tool: "fail",
                parameter: "message",
                value: json!(text),
                arguments: json!({"message": text}),
            },
        }
    }

    fn rule(&self) -> Value {
        json!({
            "tool": self.tool,
            "args": {"type": "object", "properties": {self.parameter: {"enum": [self.value]}}},
        })
    }
}

fn granted_calls(count: usize) -> Vec<(&'static str, Value)> {
    (0..count)
        .map(|call| {
            let slot = call % START_TOOLS;
            let last_allow_rule_of_slot =
                slot + (GOVERNED_ALLOW_RULES - 1 - slot) / START_TOOLS * START_TOOLS;
            let subject = RuleSubject::of(last_allow_rule_of_slot, ALLOWED);
            (subject.tool, subject.arguments)
        })
        .collect()
}

fn http_model_result(reply_body: &Value) -> Value {
    json!({
        "type": "model_result",
        "effect": FIRST_MODEL_CALL_EFFECT,
        "http": {"status": HTTP_OK, "headers": {}, "body": reply_body.to_string()},
        "now_ms": 0,
        "random": 0,
    })
}

pub fn bench_fixture(name: &str) -> Vec<u8> {
    let path = conformance_dir().join(BENCH_DIR).join(name);
    fs::read(&path).unwrap_or_else(|error| panic!("bench fixture {}: {error}", path.display()))
}

pub fn resume_journal(turns: usize) -> Vec<String> {
    let tool_output = records(RESUME_TOOL_OUTPUT_MIN_BYTES);
    let returns_records = |_: &ToolCall<'_>| -> ToolOutcome { Ok(tool_output.clone()) };
    let scenario = resume_scenario(turns);
    let mut journal = drive(&scenario, returns_records)
        .unwrap_or_else(|error| panic!("resume journal of {turns} turns: {error}"))
        .journal;
    let last_model_call = journal
        .iter()
        .rposition(|entry| is_model_called(entry))
        .expect("a driven run calls the model");
    journal.truncate(last_model_call + 1);
    journal
}

pub fn resume_input(journal: &[String]) -> Vec<u8> {
    encode(&json!({"type": "resume", "journal": journal}))
}

pub fn p99(sorted: &[u64]) -> u64 {
    assert!(!sorted.is_empty(), "p99 of no samples");
    let rank = (P99_PERCENT * sorted.len()).div_ceil(PERCENT);
    sorted[rank - 1]
}

pub fn budget_scale(value: Option<&str>) -> Result<f64, String> {
    let Some(value) = value else {
        return Ok(DEFAULT_BUDGET_SCALE);
    };
    Some(value)
        .filter(|value| is_plain_decimal(value))
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|scale| scale.is_finite() && *scale > 0.0)
        .ok_or_else(|| {
            format!("{BUDGET_SCALE_VAR} must be a decimal number above 0, got {value:?}")
        })
}

fn is_plain_decimal(value: &str) -> bool {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let only_digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    !(whole.is_empty() && fraction.is_empty()) && only_digits(whole) && only_digits(fraction)
}

pub fn over_budget(latencies: &Latencies, scale: f64) -> Vec<&'static str> {
    let budgets = Budgets::load();
    [
        (START_P99_US, latencies.start, budgets.call),
        (
            HISTORY_REQUEST_P99_MS,
            latencies.history_request,
            budgets.history_request,
        ),
        (STEP_P99_US, latencies.step, budgets.step),
        (
            OPENAI_HISTORY_REQUEST_P99_MS,
            latencies.openai_history_request,
            budgets.history_request,
        ),
        (
            ANTHROPIC_HISTORY_REQUEST_P99_MS,
            latencies.anthropic_history_request,
            budgets.history_request,
        ),
        (
            OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS,
            latencies.openai_responses_history_request,
            budgets.history_request,
        ),
        (
            GOVERNED_START_P99_US,
            latencies.governed_start,
            budgets.governed_start,
        ),
        (
            GOVERNED_TOOL_RESULT_P99_US,
            latencies.governed_tool_result,
            budgets.call,
        ),
        (GOVERNED_STEP_P99_US, latencies.governed_step, budgets.step),
        (
            GOVERNED_HISTORY_REQUEST_P99_MS,
            latencies.governed_history_request,
            budgets.history_request,
        ),
        (
            CHILD_START_P99_US,
            latencies.child_start,
            budgets.child_start,
        ),
        (
            TREE_TOOL_RESULT_P99_US,
            latencies.tree_tool_result,
            budgets.call,
        ),
        (
            TREE_HISTORY_REQUEST_P99_MS,
            latencies.tree_history_request,
            budgets.history_request,
        ),
        (TREE_STEP_P99_US, latencies.tree_step, budgets.step),
        (
            WORKFLOW_STEP_P99_US,
            latencies.workflow_step,
            budgets.workflow_step,
        ),
        (
            REDACT_LARGE_PAYLOAD_P99_US,
            latencies.redact_large_payload,
            budgets.redact_large_payload,
        ),
        (
            REDACT_HEX_PAYLOAD_P99_US,
            latencies.redact_hex_payload,
            budgets.redact_large_payload,
        ),
        (
            YAML_BOMB_PARSE_P99_MS,
            latencies.yaml_bomb_parse,
            budgets.yaml_bomb_parse,
        ),
        (
            STREAM_BATCH_64KIB_P99_US,
            latencies.stream_batch_64kib,
            budgets.stream_batch,
        ),
    ]
    .into_iter()
    .filter(|(_, measured, budget)| measured.as_secs_f64() > budget.as_secs_f64() * scale)
    .map(|(metric, ..)| metric)
    .collect()
}

fn resume_scenario(turns: usize) -> Scenario {
    let tool_turns = (0..turns).map(|turn| {
        json!({"content": [{"type": "tool_call", "id": format!("t{turn}"), "name": "echo", "arguments": {"text": "x"}}]})
    });
    let answer = json!({"content": [{"type": "text", "text": "done"}]});
    Scenario {
        name: "resume_journal".to_owned(),
        suite: Suite::Core,
        start: bench_fixture_json("history-start.json"),
        model: tool_turns
            .chain([answer])
            .map(ModelEntry::Response)
            .collect(),
        approvals: BTreeMap::new(),
        result_order: Vec::new(),
        crash_after_tool: None,
        session: None,
        tool_outputs: BTreeMap::new(),
        close: None,
        agent_file: None,
        agents_model: BTreeMap::new(),
        memory_hits: BTreeMap::new(),
        crash_after_entries: BTreeMap::new(),
        recorded_runtime: None,
        expect: Expectation {
            status: COMPLETED.to_owned(),
            reason: None,
            output: Some("done".to_owned()),
            tool_invocations: BTreeMap::new(),
        },
    }
}

fn fan_out_model_result() -> Value {
    let tool_calls: Vec<Value> = (0..FAN_OUT_TOOL_CALLS)
        .map(|index| {
            json!({"type": "tool_call", "id": format!("c{index}"), "name": "echo", "arguments": {"text": "x"}})
        })
        .collect();
    json!({"type": "model_result", "effect": FIRST_MODEL_CALL_EFFECT, "response": {"content": tool_calls}})
}

fn openai_fan_out_reply() -> Value {
    openai_tool_calls_reply(&vec![("echo", json!({"text": "x"})); FAN_OUT_TOOL_CALLS])
}

fn openai_tool_calls_reply(calls: &[(&str, Value)]) -> Value {
    let tool_calls: Vec<Value> = calls
        .iter()
        .enumerate()
        .map(|(index, (name, arguments))| {
            json!({
                "id": format!("call_{index}"),
                "type": "function",
                "function": {"name": name, "arguments": arguments.to_string()},
            })
        })
        .collect();
    json!({
        "id": "chatcmpl-bench-history",
        "object": "chat.completion",
        "created": BENCH_CREATED_AT_S,
        "model": OPENAI_BENCH_MODEL,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": null, "tool_calls": tool_calls, "refusal": null},
            "finish_reason": "tool_calls",
        }],
        "usage": {
            "prompt_tokens": FAN_OUT_REPLY_INPUT_TOKENS,
            "completion_tokens": FAN_OUT_REPLY_OUTPUT_TOKENS,
            "total_tokens": FAN_OUT_REPLY_INPUT_TOKENS + FAN_OUT_REPLY_OUTPUT_TOKENS,
        },
    })
}

fn anthropic_fan_out_reply() -> Value {
    let tool_uses: Vec<Value> = (0..FAN_OUT_TOOL_CALLS)
        .map(|index| {
            json!({"type": "tool_use", "id": format!("toolu_{index}"), "name": "echo", "input": {"text": "x"}})
        })
        .collect();
    json!({
        "id": "msg_bench_history",
        "type": "message",
        "role": "assistant",
        "model": ANTHROPIC_BENCH_MODEL,
        "content": tool_uses,
        "stop_reason": "tool_use",
        "stop_sequence": null,
        "usage": {
            "input_tokens": FAN_OUT_REPLY_INPUT_TOKENS,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
            "output_tokens": FAN_OUT_REPLY_OUTPUT_TOKENS,
        },
    })
}

fn responses_fan_out_reply() -> Value {
    let reasoning = json!({
        "id": "rs_bench_history",
        "type": "reasoning",
        "summary": [],
        "encrypted_content": responses_reasoning_ciphertext(),
    });
    let calls = (0..FAN_OUT_TOOL_CALLS).map(|index| {
        json!({
            "id": format!("fc_{index}"),
            "type": "function_call",
            "status": "completed",
            "arguments": json!({"text": "x"}).to_string(),
            "call_id": format!("call_{index}"),
            "name": "echo",
        })
    });
    json!({
        "id": "resp_bench_history",
        "object": "response",
        "created_at": BENCH_CREATED_AT_S,
        "status": "completed",
        "error": null,
        "incomplete_details": null,
        "model": RESPONSES_BENCH_MODEL,
        "output": std::iter::once(reasoning).chain(calls).collect::<Vec<Value>>(),
        "store": false,
        "usage": {
            "input_tokens": FAN_OUT_REPLY_INPUT_TOKENS,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": FAN_OUT_REPLY_OUTPUT_TOKENS,
            "output_tokens_details": {"reasoning_tokens": RESPONSES_REASONING_TOKENS},
            "total_tokens": FAN_OUT_REPLY_INPUT_TOKENS + FAN_OUT_REPLY_OUTPUT_TOKENS,
        },
    })
}

fn responses_reasoning_ciphertext() -> String {
    RESPONSES_REASONING_PREFIX
        .chars()
        .chain(RESPONSES_REASONING_FILLER.chars().cycle())
        .take(RESPONSES_REASONING_BYTES)
        .collect()
}

pub fn stream_batch() -> NextInput {
    let fixture = bench_fixture_json(STREAM_BATCH_FIXTURE);
    NextInput {
        setup: vec![encode(&fixture["start"])],
        input: encode(&fixture["stream"]),
    }
}

pub fn stream_event() -> NextInput {
    let fixture = bench_fixture_json(STREAM_BATCH_FIXTURE);
    let mut stream = fixture["stream"].clone();
    let first_text_delta = stream["events"]
        .as_array()
        .expect("the stream batch has events")
        .iter()
        .find(|event| event["event"] == SSE_TEXT_DELTA)
        .expect("the stream batch has a text delta")
        .clone();
    stream["events"] = json!([first_text_delta]);
    NextInput {
        setup: vec![encode(&fixture["start"])],
        input: encode(&stream),
    }
}

pub(crate) fn stream_batch_fixture() -> Value {
    let mut start = bench_fixture_json("start.json");
    start["v"] = json!(JOURNAL_VERSION_1);
    start["run_id"] = json!(STREAM_RUN_ID);
    start["tenant"] = json!(BENCH_TENANT);
    start["agent"]["model"] = json!(RESPONSES_BENCH_MODEL);
    start["agent"]["runtime"] = json!({});
    start["session"] = json!({
        "stream": true,
        "secrets": {"user": {
            "stream_text_secret": STREAM_TEXT_SECRET,
            "stream_call_secret": STREAM_CALL_SECRET,
        }},
    });
    let mut probe = Run::new();
    let started: Value = serde_json::from_str(&submit_ok(&mut probe, &encode(&start)))
        .expect("the core emits a JSON doc");
    json!({
        "start": start,
        "stream": {
            "type": "model_stream",
            "effect": started["ok"]["effects"][0]["seq"],
            "events": stream_batch_events(),
        },
    })
}

fn stream_batch_events() -> Vec<Value> {
    let text_deltas = STREAM_BATCH_EVENTS - responses_stream(&[]).len();
    let mut texts = vec![String::new(); text_deltas];
    texts[text_deltas / 2] = STREAM_TEXT_SECRET.to_owned();
    let filler_chars =
        (STREAM_BATCH_BYTES - batch_data_bytes(&responses_stream(&texts))) / TEXT_REPEATS_IN_BATCH;
    let mut filler = REDACTION_FILLER.chars().cycle();
    for (index, text) in texts.iter_mut().enumerate() {
        let chars = filler_chars / text_deltas + usize::from(index < filler_chars % text_deltas);
        text.extend(filler.by_ref().take(chars));
    }
    responses_stream(&texts)
}

fn batch_data_bytes(events: &[Value]) -> usize {
    events
        .iter()
        .map(|event| {
            event["data"]
                .as_str()
                .expect("an SSE event carries its data as text")
                .len()
        })
        .sum()
}

fn responses_stream(texts: &[String]) -> Vec<Value> {
    let message = |status: &str, content: Value| json!({"id": STREAM_MESSAGE_ID, "type": "message", "role": "assistant", "status": status, "content": content});
    let mut events = vec![
        (
            "response.created",
            json!({"response": {
                "id": "resp_bench_stream",
                "object": "response",
                "created_at": BENCH_CREATED_AT_S,
                "model": RESPONSES_BENCH_MODEL,
                "status": "in_progress",
                "output": [],
                "usage": null,
            }}),
        ),
        (
            SSE_ITEM_ADDED,
            json!({"output_index": 0, "item": message("in_progress", json!([]))}),
        ),
    ];
    events.extend(texts.iter().map(|text| {
        (
            SSE_TEXT_DELTA,
            json!({"item_id": STREAM_MESSAGE_ID, "output_index": 0, "content_index": 0, "delta": text}),
        )
    }));
    events.push((
        SSE_ITEM_DONE,
        json!({"output_index": 0, "item": message(
            "completed",
            json!([{"type": "output_text", "text": texts.concat(), "annotations": []}]),
        )}),
    ));
    for call in 0..STREAM_CALLS {
        events.extend(streamed_call(call));
    }
    events
        .into_iter()
        .enumerate()
        .map(|(sequence, (kind, mut data))| {
            data["type"] = json!(kind);
            data["sequence_number"] = json!(sequence);
            json!({"event": kind, "data": data.to_string()})
        })
        .collect()
}

fn streamed_call(call: usize) -> Vec<(&'static str, Value)> {
    let output_index = call + 1;
    let item_id = format!("fc_bench_stream_{call}");
    let text = match call {
        STREAM_SECRET_CALL => STREAM_CALL_SECRET.to_owned(),
        _ => format!("desk {call}"),
    };
    let (head, tail) = text.split_at(text.len() / 2);
    let arguments = json!({"text": text}).to_string();
    let item = |status: &str, arguments: &str| {
        json!({
            "id": item_id,
            "type": "function_call",
            "status": status,
            "arguments": arguments,
            "call_id": format!("call_bench_stream_{call}"),
            "name": "echo",
        })
    };
    let argument_delta = |delta: &str| {
        (
            SSE_ARGUMENTS_DELTA,
            json!({"item_id": item_id, "output_index": output_index, "delta": delta}),
        )
    };
    vec![
        (
            SSE_ITEM_ADDED,
            json!({"output_index": output_index, "item": item("in_progress", "")}),
        ),
        argument_delta(r#"{"text":""#),
        argument_delta(head),
        argument_delta(tail),
        argument_delta(r#""}"#),
        (
            SSE_ARGUMENTS_DONE,
            json!({"item_id": item_id, "output_index": output_index, "arguments": arguments}),
        ),
        (
            SSE_ITEM_DONE,
            json!({"output_index": output_index, "item": item("completed", &arguments)}),
        ),
    ]
}

fn is_model_called(entry: &str) -> bool {
    let entry: Value = serde_json::from_str(entry).expect("journal entries are JSON");
    entry["type"] == "model_called"
}

fn bench_fixture_json(name: &str) -> Value {
    serde_json::from_slice(&bench_fixture(name))
        .unwrap_or_else(|error| panic!("bench fixture {name}: {error}"))
}

fn submit_ok(run: &mut Run, input: &[u8]) -> String {
    let doc = run.handle_json(input);
    assert!(
        doc.starts_with(r#"{"ok":"#),
        "core refused a bench input: {doc}"
    );
    doc
}

fn encode(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("a JSON value always encodes")
}
