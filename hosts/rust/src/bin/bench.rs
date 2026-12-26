use std::env::{self, VarError};
use std::hint::black_box;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use hawser_agents_core::Run;
use hawser_agents_core::redact::redact_text;
use hawser_agents_core::yaml;
use hawser_agents_host_rust::{
    ANTHROPIC_HISTORY_REQUEST_P99_MS, BUDGET_SCALE_VAR, CHILD_START_P99_US,
    GOVERNED_HISTORY_REQUEST_P99_MS, GOVERNED_MODEL_RESULT_FIXTURE, GOVERNED_START_FIXTURE,
    GOVERNED_START_P99_US, GOVERNED_STEP_P99_US, GOVERNED_TOOL_RESULT_FIXTURE,
    GOVERNED_TOOL_RESULT_P99_US, HISTORY_REQUEST_P99_MS, HistorySetup, LargeRedaction, Latencies,
    NextInput, OPENAI_HISTORY_REQUEST_P99_MS, OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS,
    ProviderCodec, REDACT_HEX_PAYLOAD_P99_US, REDACT_LARGE_PAYLOAD_P99_US, START_P99_US,
    STEP_P99_US, STREAM_BATCH_1EVENT_P99_US, STREAM_BATCH_64KIB_P99_US,
    TREE_HISTORY_REQUEST_P99_MS, TREE_STEP_P99_US, TREE_TOOL_RESULT_P99_US, WORKFLOW_STEP_P99_US,
    YAML_BOMB_PARSE_P99_MS, YamlBomb, bench_fixture, budget_scale, child_start,
    governed_step_model_result, large_hex_redaction, large_redaction, over_budget, p99,
    resume_input, resume_journal, stream_batch, stream_event, tree_step, tree_tool_result,
    workflow_step, yaml_bombs,
};
use serde_json::{Value, json};

const HISTORY_REQUEST_MIN_BYTES: usize = 1_048_576;
const NANOS_PER_MICRO: f64 = 1e3;
const NANOS_PER_MILLI: f64 = 1e6;
const REFUSED_DOC_PREVIEW_CHARS: usize = 200;

struct Iterations {
    warm_up: usize,
    measured: usize,
}

const CALL_ITERATIONS: Iterations = Iterations {
    warm_up: 1_000,
    measured: 10_000,
};
const HISTORY_REQUEST_ITERATIONS: Iterations = Iterations {
    warm_up: 100,
    measured: 1_000,
};
const STEP_ITERATIONS: Iterations = Iterations {
    warm_up: 1_000,
    measured: 10_000,
};
const RESUME_ITERATIONS: Iterations = Iterations {
    warm_up: 100,
    measured: 1_000,
};
const WORKFLOW_STEP_ITERATIONS: Iterations = Iterations {
    warm_up: 100,
    measured: 1_000,
};

const REDACTION_ITERATIONS: Iterations = Iterations {
    warm_up: 200,
    measured: 2_000,
};

const STREAM_BATCH_ITERATIONS: Iterations = Iterations {
    warm_up: 200,
    measured: 2_000,
};

const YAML_BOMB_ITERATIONS: Iterations = Iterations {
    warm_up: 2,
    measured: 20,
};

const INVALID_CONFIGURATION: u8 = 2;
const OVER_BUDGET: u8 = 3;

fn main() -> ExitCode {
    let scale = match scale_from_environment() {
        Ok(scale) => scale,
        Err(problem) => {
            eprintln!("{problem}");
            return ExitCode::from(INVALID_CONFIGURATION);
        }
    };
    let (history_request, history_request_decode) =
        history_request_latencies(&HistorySetup::load());
    let [
        (openai_history_request, _),
        (anthropic_history_request, _),
        (openai_responses_history_request, _),
    ] = ProviderCodec::ALL
        .map(|codec| history_request_latencies(&HistorySetup::load_provider(codec)));
    let (governed_history_request, _) = history_request_latencies(&HistorySetup::load_governed());
    let (tree_history_request, _) = history_request_latencies(&HistorySetup::load_tree());
    let governed_start = bench_fixture(GOVERNED_START_FIXTURE);
    let latencies = Latencies {
        start: start_latency(&bench_fixture("start.json")),
        history_request,
        history_request_decode,
        step: next_input_latency(
            &STEP_ITERATIONS,
            &[bench_fixture("start.json")],
            &bench_fixture("step-model-result.json"),
        ),
        resume32: resume_latency(32),
        resume64: resume_latency(64),
        openai_history_request,
        anthropic_history_request,
        openai_responses_history_request,
        governed_start: start_latency(&governed_start),
        governed_tool_result: next_input_latency(
            &CALL_ITERATIONS,
            &[
                governed_start.clone(),
                bench_fixture(GOVERNED_MODEL_RESULT_FIXTURE),
            ],
            &bench_fixture(GOVERNED_TOOL_RESULT_FIXTURE),
        ),
        governed_step: next_input_latency(
            &STEP_ITERATIONS,
            &[governed_start],
            &governed_step_model_result(),
        ),
        governed_history_request,
        child_start: measured(&CALL_ITERATIONS, &child_start()),
        tree_tool_result: measured(&CALL_ITERATIONS, &tree_tool_result()),
        tree_history_request,
        tree_step: measured(&STEP_ITERATIONS, &tree_step()),
        workflow_step: measured(&WORKFLOW_STEP_ITERATIONS, &workflow_step()),
        redact_large_payload: redaction_latency(&large_redaction()),
        redact_hex_payload: redaction_latency(&large_hex_redaction()),
        yaml_bomb_parse: yaml_bomb_latency(&yaml_bombs()),
        stream_batch_64kib: measured(&STREAM_BATCH_ITERATIONS, &stream_batch()),
        stream_batch_1event: measured(&CALL_ITERATIONS, &stream_event()),
    };
    println!("{}", report_line(&latencies));
    let exceeded = over_budget(&latencies, scale);
    if exceeded.is_empty() {
        return ExitCode::SUCCESS;
    }
    eprintln!("over budget: {}", exceeded.join(", "));
    ExitCode::from(OVER_BUDGET)
}

fn scale_from_environment() -> Result<f64, String> {
    match env::var(BUDGET_SCALE_VAR) {
        Ok(value) => budget_scale(Some(&value)),
        Err(VarError::NotPresent) => budget_scale(None),
        Err(VarError::NotUnicode(_)) => Err(format!("{BUDGET_SCALE_VAR} must be valid UTF-8")),
    }
}

fn start_latency(start: &[u8]) -> Duration {
    next_input_latency(&CALL_ITERATIONS, &[], start)
}

fn next_input_latency(iterations: &Iterations, setup: &[Vec<u8>], input: &[u8]) -> Duration {
    p99_of(iterations, || {
        let mut run = Run::new();
        for earlier in setup {
            ok(run.handle_json(earlier));
        }
        let (elapsed, doc) = timed(|| run.handle_json(black_box(input)));
        ok(doc);
        elapsed
    })
}

fn measured(iterations: &Iterations, next: &NextInput) -> Duration {
    next_input_latency(iterations, &next.setup, &next.input)
}

fn redaction_latency(redaction: &LargeRedaction) -> Duration {
    p99_of(&REDACTION_ITERATIONS, || {
        let (elapsed, redacted) =
            timed(|| redact_text(&redaction.matcher, black_box(&redaction.payload)));
        assert!(
            redacted.contains(&redaction.marker),
            "the large payload kept its secret"
        );
        elapsed
    })
}

fn yaml_bomb_latency(bombs: &[YamlBomb]) -> Duration {
    bombs
        .iter()
        .map(|bomb| {
            p99_of(&YAML_BOMB_ITERATIONS, || {
                let (elapsed, parsed) = timed(|| yaml::parse(black_box(&bomb.text)));
                assert!(
                    parsed.is_err_and(|error| error.message.ends_with(bomb.refusal)),
                    "{} was not refused",
                    bomb.case
                );
                elapsed
            })
        })
        .max()
        .expect("at least one YAML bomb")
}

fn history_request_latencies(setup: &HistorySetup) -> (Duration, Duration) {
    let (handled, decoded): (Vec<Duration>, Vec<Duration>) =
        samples(&HISTORY_REQUEST_ITERATIONS, || {
            let mut run = setup.ready_run();
            let (handled, doc) = timed(|| run.handle_json(black_box(setup.last_tool_result())));
            let doc = ok(doc);
            let (decoded, request) = timed(|| decode_request(black_box(&doc)));
            assert!(
                request.len() >= HISTORY_REQUEST_MIN_BYTES,
                "history request has {} bytes, below {HISTORY_REQUEST_MIN_BYTES}",
                request.len()
            );
            (handled, decoded)
        })
        .into_iter()
        .unzip();
    (p99_duration(handled), p99_duration(decoded))
}

fn resume_latency(turns: usize) -> Duration {
    let input = resume_input(&resume_journal(turns));
    p99_of(&RESUME_ITERATIONS, || {
        let (elapsed, (_run, doc)) = timed(|| {
            let mut run = Run::new();
            let doc = run.handle_json(black_box(&input));
            (run, doc)
        });
        ok(doc);
        elapsed
    })
}

fn decode_request(doc: &str) -> String {
    let doc: Value = serde_json::from_str(doc).expect("the core emits a JSON doc");
    match &doc["ok"]["effects"][0]["request"] {
        Value::String(request) => request.clone(),
        other => panic!("history doc has no model_call request, found {other}"),
    }
}

fn timed<T>(work: impl FnOnce() -> T) -> (Duration, T) {
    let started = Instant::now();
    let result = work();
    (started.elapsed(), result)
}

fn ok(doc: String) -> String {
    assert!(
        doc.starts_with(r#"{"ok":"#),
        "core refused a bench input: {}",
        doc.chars()
            .take(REFUSED_DOC_PREVIEW_CHARS)
            .collect::<String>()
    );
    doc
}

fn samples<T>(iterations: &Iterations, mut sample: impl FnMut() -> T) -> Vec<T> {
    for _ in 0..iterations.warm_up {
        black_box(sample());
    }
    (0..iterations.measured).map(|_| sample()).collect()
}

fn p99_of(iterations: &Iterations, sample: impl FnMut() -> Duration) -> Duration {
    p99_duration(samples(iterations, sample))
}

fn p99_duration(samples: Vec<Duration>) -> Duration {
    let mut nanos: Vec<u64> = samples
        .into_iter()
        .map(|sample| u64::try_from(sample.as_nanos()).expect("a sample fits in u64 nanoseconds"))
        .collect();
    nanos.sort_unstable();
    Duration::from_nanos(p99(&nanos))
}

fn report_line(latencies: &Latencies) -> Value {
    json!({
        "host": "rust",
        START_P99_US: micros(latencies.start),
        HISTORY_REQUEST_P99_MS: millis(latencies.history_request),
        "history_request_decode_p99_ms": millis(latencies.history_request_decode),
        STEP_P99_US: micros(latencies.step),
        "resume32_p99_ms": millis(latencies.resume32),
        "resume64_p99_ms": millis(latencies.resume64),
        OPENAI_HISTORY_REQUEST_P99_MS: millis(latencies.openai_history_request),
        ANTHROPIC_HISTORY_REQUEST_P99_MS: millis(latencies.anthropic_history_request),
        OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS: millis(latencies.openai_responses_history_request),
        GOVERNED_START_P99_US: micros(latencies.governed_start),
        GOVERNED_TOOL_RESULT_P99_US: micros(latencies.governed_tool_result),
        GOVERNED_STEP_P99_US: micros(latencies.governed_step),
        GOVERNED_HISTORY_REQUEST_P99_MS: millis(latencies.governed_history_request),
        CHILD_START_P99_US: micros(latencies.child_start),
        TREE_TOOL_RESULT_P99_US: micros(latencies.tree_tool_result),
        TREE_HISTORY_REQUEST_P99_MS: millis(latencies.tree_history_request),
        TREE_STEP_P99_US: micros(latencies.tree_step),
        WORKFLOW_STEP_P99_US: micros(latencies.workflow_step),
        REDACT_LARGE_PAYLOAD_P99_US: micros(latencies.redact_large_payload),
        REDACT_HEX_PAYLOAD_P99_US: micros(latencies.redact_hex_payload),
        YAML_BOMB_PARSE_P99_MS: millis(latencies.yaml_bomb_parse),
        STREAM_BATCH_64KIB_P99_US: micros(latencies.stream_batch_64kib),
        STREAM_BATCH_1EVENT_P99_US: micros(latencies.stream_batch_1event),
    })
}

fn micros(duration: Duration) -> f64 {
    duration.as_nanos() as f64 / NANOS_PER_MICRO
}

fn millis(duration: Duration) -> f64 {
    duration.as_nanos() as f64 / NANOS_PER_MILLI
}
