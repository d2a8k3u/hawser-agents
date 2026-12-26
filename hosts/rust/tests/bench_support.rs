use std::time::Duration;

use hawser_agents_core::Run;
use hawser_agents_core::redact::redact_text;
use hawser_agents_host_rust::{
    ANTHROPIC_HISTORY_REQUEST_P99_MS, CHILD_START_P99_US, GOVERNED_HISTORY_REQUEST_P99_MS,
    GOVERNED_START_P99_US, GOVERNED_STEP_P99_US, GOVERNED_TOOL_RESULT_P99_US,
    HISTORY_REQUEST_P99_MS, LARGE_REDACTION_PAYLOAD_BYTES, Latencies,
    OPENAI_HISTORY_REQUEST_P99_MS, OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS, ProviderCodec,
    REDACT_HEX_PAYLOAD_P99_US, REDACT_LARGE_PAYLOAD_P99_US, START_P99_US, STEP_P99_US,
    STREAM_BATCH_64KIB_P99_US, STREAM_BATCH_BYTES, STREAM_BATCH_FIXTURE,
    TREE_HISTORY_REQUEST_P99_MS, TREE_STEP_P99_US, TREE_TOOL_RESULT_P99_US, WORKFLOW_STEP_P99_US,
    YAML_BOMB_PARSE_P99_MS, bench_fixture, budget_scale, large_hex_redaction, large_redaction,
    over_budget, p99, resume_input, resume_journal,
};
use serde_json::Value;

const RESUME_TOOL_OUTPUT_MIN_BYTES: usize = 32_768;

fn entry_type(entry: &Value) -> &str {
    entry["type"].as_str().unwrap()
}

fn at_budget() -> Latencies {
    Latencies {
        start: Duration::from_micros(50),
        history_request: Duration::from_millis(10),
        history_request_decode: Duration::from_secs(60),
        step: Duration::from_micros(500),
        resume32: Duration::from_secs(60),
        resume64: Duration::from_secs(60),
        openai_history_request: Duration::from_millis(10),
        anthropic_history_request: Duration::from_millis(10),
        openai_responses_history_request: Duration::from_millis(10),
        governed_start: Duration::from_micros(250),
        governed_tool_result: Duration::from_micros(50),
        governed_step: Duration::from_micros(500),
        governed_history_request: Duration::from_millis(10),
        child_start: Duration::from_millis(1),
        tree_tool_result: Duration::from_micros(50),
        tree_history_request: Duration::from_millis(10),
        tree_step: Duration::from_micros(500),
        workflow_step: Duration::from_millis(1),
        redact_large_payload: Duration::from_millis(1),
        redact_hex_payload: Duration::from_millis(1),
        yaml_bomb_parse: Duration::from_secs(1),
        stream_batch_64kib: Duration::from_millis(2),
        stream_batch_1event: Duration::from_secs(60),
    }
}

#[test]
fn stream_batch_fixture_has_256_events_64_kib_4_calls_2_secrets() {
    let fixture: Value = serde_json::from_slice(&bench_fixture(STREAM_BATCH_FIXTURE)).unwrap();
    let events = fixture["stream"]["events"].as_array().unwrap();
    let data: Vec<&str> = events
        .iter()
        .map(|event| event["data"].as_str().unwrap())
        .collect();
    let parsed: Vec<Value> = data
        .iter()
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    let calls = |kind: &str| {
        parsed
            .iter()
            .filter(|event| event["type"] == kind && event["item"]["type"] == "function_call")
            .count()
    };
    let text_delta_bytes: Vec<usize> = data
        .iter()
        .zip(&parsed)
        .filter(|(_, event)| event["type"] == "response.output_text.delta")
        .map(|(data, _)| data.len())
        .collect();
    let batch_bytes: usize = data.iter().map(|data| data.len()).sum();
    let secrets: Vec<&str> = fixture["start"]["session"]["secrets"]["user"]
        .as_object()
        .unwrap()
        .values()
        .map(|secret| secret.as_str().unwrap())
        .collect();

    assert_eq!(events.len(), 256);
    assert!(!text_delta_bytes.is_empty());
    assert!(
        (STREAM_BATCH_BYTES - text_delta_bytes[0]..=STREAM_BATCH_BYTES).contains(&batch_bytes),
        "{batch_bytes} bytes"
    );
    assert_eq!(
        (
            calls("response.output_item.added"),
            calls("response.output_item.done")
        ),
        (4, 4)
    );
    assert_eq!(secrets.len(), 2);
    for secret in secrets {
        assert!(
            data.iter().any(|data| data.contains(secret)),
            "{secret} absent from the batch"
        );
    }
    assert_eq!(fixture["stream"]["type"], "model_stream");
    assert_eq!(fixture["start"]["session"]["stream"], true);
}

#[test]
fn over_budget_names_a_slow_stream_batch() {
    let stream_batch_over = Latencies {
        stream_batch_64kib: Duration::from_micros(2_001),
        stream_batch_1event: Duration::from_secs(60),
        ..at_budget()
    };

    assert_eq!(
        over_budget(&stream_batch_over, 1.0),
        [STREAM_BATCH_64KIB_P99_US]
    );
}

#[test]
fn responses_history_fixture_routes_to_responses() {
    let fixture: Value = serde_json::from_slice(&bench_fixture(
        ProviderCodec::OpenAiResponses.fixture_name(),
    ))
    .unwrap();
    let doc: Value = serde_json::from_str(
        &Run::new().handle_json(&serde_json::to_vec(&fixture["start"]).unwrap()),
    )
    .unwrap();
    let run_started: Value =
        serde_json::from_str(doc["ok"]["entries"][0].as_str().unwrap()).unwrap();

    assert_eq!(
        run_started["agent"]["runtime"]["chain"][0]["api"],
        "responses"
    );
    assert_eq!(doc["ok"]["effects"][0]["http"]["path"], "/responses");
}

#[test]
fn over_budget_names_a_slow_yaml_bomb_refusal() {
    let yaml_bomb_over = Latencies {
        yaml_bomb_parse: Duration::from_millis(1_001),
        ..at_budget()
    };

    assert_eq!(over_budget(&yaml_bomb_over, 1.0), [YAML_BOMB_PARSE_P99_MS]);
}

#[test]
fn over_budget_names_a_slow_large_payload_redaction() {
    let redaction_over = Latencies {
        redact_large_payload: Duration::from_micros(1_001),
        ..at_budget()
    };

    assert_eq!(
        over_budget(&redaction_over, 1.0),
        [REDACT_LARGE_PAYLOAD_P99_US]
    );
}

#[test]
fn over_budget_names_a_slow_hex_payload_redaction() {
    let hex_redaction_over = Latencies {
        redact_hex_payload: Duration::from_micros(1_001),
        ..at_budget()
    };

    assert_eq!(
        over_budget(&hex_redaction_over, 1.0),
        [REDACT_HEX_PAYLOAD_P99_US]
    );
}

#[test]
fn large_redaction_payloads_hold_one_secret_in_64_kib() {
    for redaction in [large_redaction(), large_hex_redaction()] {
        let redacted = redact_text(&redaction.matcher, &redaction.payload);

        assert_eq!(redaction.payload.len(), LARGE_REDACTION_PAYLOAD_BYTES);
        assert_eq!(redacted.matches(&redaction.marker).count(), 1);
    }
}

#[test]
fn over_budget_names_each_exceeded_tree_row() {
    let child_start_and_workflow_step_over = Latencies {
        child_start: Duration::from_micros(1_001),
        workflow_step: Duration::from_micros(1_001),
        ..at_budget()
    };
    let tool_result_history_request_step_over = Latencies {
        tree_tool_result: Duration::from_micros(51),
        tree_history_request: Duration::from_micros(10_001),
        tree_step: Duration::from_micros(501),
        ..at_budget()
    };

    assert_eq!(
        over_budget(&child_start_and_workflow_step_over, 1.0),
        [CHILD_START_P99_US, WORKFLOW_STEP_P99_US]
    );
    assert_eq!(
        over_budget(&tool_result_history_request_step_over, 1.0),
        [
            TREE_TOOL_RESULT_P99_US,
            TREE_HISTORY_REQUEST_P99_MS,
            TREE_STEP_P99_US
        ]
    );
}

#[test]
fn resume_journal_has_t_turns_and_ends_with_model_call() {
    let journal = resume_journal(3);
    let entries: Vec<Value> = journal
        .iter()
        .map(|entry| serde_json::from_str(entry).unwrap())
        .collect();
    let tool_outputs: Vec<usize> = entries
        .iter()
        .filter(|entry| entry_type(entry) == "tool_returned")
        .map(|entry| entry["output"].to_string().len())
        .collect();

    assert_eq!(tool_outputs.len(), 3);
    for output_bytes in &tool_outputs {
        assert!(
            *output_bytes >= RESUME_TOOL_OUTPUT_MIN_BYTES,
            "{output_bytes}"
        );
    }
    assert_eq!(entry_type(entries.last().unwrap()), "model_called");

    let doc: Value =
        serde_json::from_str(&Run::new().handle_json(&resume_input(&journal))).unwrap();
    let effect_types: Vec<&str> = doc["ok"]["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(entry_type)
        .collect();

    assert_eq!(effect_types, ["model_call"]);
}

#[test]
fn p99_uses_ceil_index() {
    for (samples, expected_index) in [(100, 98), (1_000, 989), (10_000, 9_899), (1, 0)] {
        let sorted: Vec<u64> = (0..samples).collect();

        assert_eq!(p99(&sorted), expected_index, "n = {samples}");
    }
}

#[test]
fn over_budget_names_each_exceeded_metric() {
    let start_over = Latencies {
        start: Duration::from_micros(51),
        ..at_budget()
    };
    let history_request_and_step_over = Latencies {
        history_request: Duration::from_micros(10_100),
        step: Duration::from_micros(501),
        ..at_budget()
    };

    let anthropic_over = Latencies {
        anthropic_history_request: Duration::from_micros(10_001),
        ..at_budget()
    };
    let governed_start_over = Latencies {
        governed_start: Duration::from_micros(251),
        ..at_budget()
    };
    let governed_tool_result_over = Latencies {
        governed_tool_result: Duration::from_micros(51),
        ..at_budget()
    };
    let governed_step_and_history_request_over = Latencies {
        governed_step: Duration::from_micros(501),
        governed_history_request: Duration::from_micros(10_001),
        ..at_budget()
    };

    assert_eq!(over_budget(&at_budget(), 1.0), Vec::<&str>::new());
    assert_eq!(over_budget(&start_over, 1.0), [START_P99_US]);
    assert_eq!(
        over_budget(&history_request_and_step_over, 1.0),
        [HISTORY_REQUEST_P99_MS, STEP_P99_US]
    );
    assert_eq!(
        over_budget(&anthropic_over, 1.0),
        [ANTHROPIC_HISTORY_REQUEST_P99_MS]
    );
    assert_eq!(
        over_budget(&governed_start_over, 1.0),
        [GOVERNED_START_P99_US]
    );
    assert_eq!(
        over_budget(&governed_tool_result_over, 1.0),
        [GOVERNED_TOOL_RESULT_P99_US]
    );
    assert_eq!(
        over_budget(&governed_step_and_history_request_over, 1.0),
        [GOVERNED_STEP_P99_US, GOVERNED_HISTORY_REQUEST_P99_MS]
    );
}

#[test]
fn budget_scale_applies_and_rejects_invalid() {
    let twice_budget = Latencies {
        start: Duration::from_micros(100),
        history_request: Duration::from_millis(20),
        step: Duration::from_millis(1),
        openai_history_request: Duration::from_millis(20),
        anthropic_history_request: Duration::from_millis(20),
        governed_start: Duration::from_micros(500),
        governed_tool_result: Duration::from_micros(100),
        governed_step: Duration::from_millis(1),
        governed_history_request: Duration::from_millis(20),
        ..at_budget()
    };

    assert_eq!(budget_scale(None), Ok(1.0));
    assert_eq!(budget_scale(Some("0.001")), Ok(0.001));
    assert_eq!(budget_scale(Some("2")), Ok(2.0));
    assert_eq!(over_budget(&twice_budget, 2.0), Vec::<&str>::new());
    assert_eq!(
        over_budget(&at_budget(), 0.001),
        [
            START_P99_US,
            HISTORY_REQUEST_P99_MS,
            STEP_P99_US,
            OPENAI_HISTORY_REQUEST_P99_MS,
            ANTHROPIC_HISTORY_REQUEST_P99_MS,
            OPENAI_RESPONSES_HISTORY_REQUEST_P99_MS,
            GOVERNED_START_P99_US,
            GOVERNED_TOOL_RESULT_P99_US,
            GOVERNED_STEP_P99_US,
            GOVERNED_HISTORY_REQUEST_P99_MS,
            CHILD_START_P99_US,
            TREE_TOOL_RESULT_P99_US,
            TREE_HISTORY_REQUEST_P99_MS,
            TREE_STEP_P99_US,
            WORKFLOW_STEP_P99_US,
            REDACT_LARGE_PAYLOAD_P99_US,
            REDACT_HEX_PAYLOAD_P99_US,
            YAML_BOMB_PARSE_P99_MS,
            STREAM_BATCH_64KIB_P99_US
        ]
    );
    for invalid in ["abc", "", "0", "-1", "NaN", "inf", "1e-3", "+1", "."] {
        let Err(problem) = budget_scale(Some(invalid)) else {
            panic!("{invalid:?} accepted");
        };

        assert!(problem.contains("HAWSER_AGENTS_BUDGET_SCALE"), "{problem}");
    }
}
