use hawser_agents_core::Run;
use serde_json::{Value, json};

fn bytes(input: &Value) -> Vec<u8> {
    serde_json::to_vec(input).unwrap()
}

fn start() -> Value {
    json!({
        "type": "start",
        "run_id": "r1",
        "agent": {
            "name": "a",
            "model": "m",
            "instructions": "be brief",
            "tools": [
                {"name": "add", "description": "Add", "parameters": {"type": "object"}},
                {"name": "echo", "description": "Echo", "parameters": {"type": "object"}},
                {
                    "name": "delete",
                    "description": "Delete",
                    "parameters": {"type": "object"},
                    "requires_approval": true,
                },
            ],
        },
        "input": "hi",
    })
}

fn model_result(effect: u64, content: Value) -> Value {
    json!({"type": "model_result", "effect": effect, "response": {"content": content}})
}

fn tool_call(id: &str, name: &str) -> Value {
    json!({"type": "tool_call", "id": id, "name": name, "arguments": {"a": 1.0}})
}

fn tool_output(effect: u64) -> Value {
    json!({"type": "tool_result", "effect": effect, "output": {"ok": true}})
}

fn approval(effect: u64) -> Value {
    json!({"type": "approval", "effect": effect, "approved": true})
}

fn answer(effect: u64) -> Value {
    model_result(effect, json!([{"type": "text", "text": "done"}]))
}

fn parsed(doc: &str) -> Value {
    serde_json::from_str(doc).unwrap()
}

fn entries(doc: &str) -> Vec<String> {
    let doc = parsed(doc);
    let entries = doc["ok"]["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("expected an ok doc, got {doc}"));
    entries
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect()
}

fn status(doc: &str) -> String {
    parsed(doc)["ok"]["status"].as_str().unwrap().to_owned()
}

fn effects_text(doc: &str) -> &str {
    let prefix = r#"{"ok":{"effects":"#;
    let end = doc
        .rfind(r#","entries":["#)
        .unwrap_or_else(|| panic!("expected an ok doc, got {doc}"));
    assert!(doc.starts_with(prefix), "{doc}");
    &doc[prefix.len()..end]
}

fn resume(run: &mut Run, journal: &[String]) -> String {
    run.handle_json(&bytes(&json!({"type": "resume", "journal": journal})))
}

struct Recording {
    journal: Vec<String>,
    docs: Vec<String>,
    input_seqs: Vec<usize>,
}

fn record(inputs: &[Value]) -> Recording {
    let mut run = Run::new();
    let mut recording = Recording {
        journal: Vec::new(),
        docs: Vec::new(),
        input_seqs: Vec::new(),
    };
    for input in inputs {
        let doc = run.handle_json(&bytes(input));
        recording.input_seqs.push(recording.journal.len());
        recording.journal.extend(entries(&doc));
        recording.docs.push(doc);
    }
    recording
}

fn three_tool_calls() -> Vec<Value> {
    vec![
        start(),
        model_result(
            1,
            json!([
                tool_call("c1", "add"),
                tool_call("c2", "echo"),
                tool_call("c3", "add"),
            ]),
        ),
    ]
}

const APPROVED_DELETE_TOOL_CALL: u64 = 7;
const SECOND_MODEL_CALL: u64 = 9;

fn uninterrupted_run() -> Vec<Value> {
    vec![
        start(),
        model_result(
            1,
            json!([tool_call("c1", "echo"), tool_call("c2", "delete")]),
        ),
        tool_output(3),
        approval(4),
        tool_output(APPROVED_DELETE_TOOL_CALL),
        answer(SECOND_MODEL_CALL),
    ]
}

#[test]
fn resume_full_journal_reemits_outstanding_effects() {
    let original = record(&three_tool_calls());

    let doc = resume(&mut Run::new(), &original.journal);

    assert_eq!(entries(&doc), Vec::<String>::new());
    assert_eq!(effects_text(&doc), effects_text(&original.docs[1]));
    assert_eq!(parsed(&doc)["ok"]["effects"].as_array().unwrap().len(), 3);
    assert_eq!(status(&doc), "running");
}

#[test]
fn resume_every_prefix_reaches_same_final_journal() {
    let inputs = uninterrupted_run();
    let original = record(&inputs);

    for cut in 1..=original.journal.len() {
        let mut run = Run::new();
        let mut journal = original.journal[..cut].to_vec();

        journal.extend(entries(&resume(&mut run, &journal)));
        for (input, &seq) in inputs.iter().zip(&original.input_seqs) {
            if seq >= cut {
                journal.extend(entries(&run.handle_json(&bytes(input))));
            }
        }

        assert_eq!(journal, original.journal, "cut after {cut} entries");
    }
}

#[test]
fn resume_prefix_ending_mid_output_emits_missing_entries() {
    let original = record(&three_tool_calls());
    let after_model_responded = original.input_seqs[1] + 1;

    let doc = resume(&mut Run::new(), &original.journal[..after_model_responded]);

    assert_eq!(entries(&doc), original.journal[after_model_responded..]);
    assert_eq!(effects_text(&doc), effects_text(&original.docs[1]));
    assert_eq!(status(&doc), "running");
}

#[test]
fn resume_completed_journal_is_completed() {
    let original = record(&uninterrupted_run());
    let mut run = Run::new();

    let doc = resume(&mut run, &original.journal);
    let next = run.handle_json(&bytes(&answer(SECOND_MODEL_CALL)));

    assert_eq!(entries(&doc), Vec::<String>::new());
    assert_eq!(effects_text(&doc), "[]");
    assert_eq!(status(&doc), "completed");
    assert_eq!(parsed(&next)["error"]["kind"], "unexpected_input", "{next}");
}

#[test]
fn pending_effects_stable_across_repeated_resumes() {
    let original = record(&uninterrupted_run());
    let through_second_model_call = &original.journal[..=SECOND_MODEL_CALL as usize];
    let live_doc_with_second_model_call = &original.docs[4];

    let first = resume(&mut Run::new(), through_second_model_call);
    let second = resume(&mut Run::new(), through_second_model_call);

    assert_eq!(first, second);
    assert_eq!(
        effects_text(&first),
        effects_text(live_doc_with_second_model_call)
    );
}

#[test]
fn resume_on_started_run_is_unexpected() {
    let journal = record(&three_tool_calls()).journal;
    let mut untouched = Run::new();
    untouched.handle_json(&bytes(&start()));
    let expected = untouched.handle_json(&bytes(&answer(1)));
    let mut run = Run::new();
    run.handle_json(&bytes(&start()));

    let rejection = resume(&mut run, &journal);
    let after_rejection = run.handle_json(&bytes(&answer(1)));

    assert_eq!(
        parsed(&rejection)["error"]["kind"],
        "unexpected_input",
        "{rejection}"
    );
    assert_eq!(status(&expected), "completed");
    assert_eq!(after_rejection, expected);
}

fn replaced(journal: &[String], seq: usize, entry: &str) -> Vec<String> {
    let mut journal = journal.to_vec();
    journal[seq] = entry.to_owned();
    journal
}

fn appended(journal: &[String], entry: &str) -> Vec<String> {
    let mut journal = journal.to_vec();
    journal.push(entry.to_owned());
    journal
}

const TAMPERED_TOOL: &str = "evil_tool";

struct Rejected {
    case: &'static str,
    journal: Vec<String>,
    kind: &'static str,
    seq: u64,
}

fn rejected(case: &'static str, journal: Vec<String>, kind: &'static str, seq: u64) -> Rejected {
    Rejected {
        case,
        journal,
        kind,
        seq,
    }
}

fn invalid_journals() -> Vec<Rejected> {
    let run = record(&uninterrupted_run()).journal;
    vec![
        rejected("empty", vec![], "invalid_journal", 0),
        rejected(
            "first entry model_called",
            vec![r#"{"seq":0,"type":"model_called","v":0}"#.to_owned()],
            "invalid_journal",
            0,
        ),
        rejected(
            "unparseable entry",
            replaced(&run[..3], 2, "{"),
            "invalid_journal",
            2,
        ),
        rejected(
            "unknown entry type",
            replaced(&run[..3], 2, r#"{"type":"bogus","seq":2,"v":0}"#),
            "invalid_journal",
            2,
        ),
        rejected(
            "entry not an object",
            replaced(&run[..3], 2, "[]"),
            "invalid_journal",
            2,
        ),
        rejected(
            "effect entry missing a field",
            replaced(&run[..4], 3, r#"{"seq":3,"type":"tool_called","v":0}"#),
            "invalid_journal",
            3,
        ),
        rejected(
            "wrong version",
            replaced(&run[..2], 1, r#"{"seq":1,"type":"model_called","v":1}"#),
            "invalid_journal",
            1,
        ),
    ]
}

fn divergent_journals() -> Vec<Rejected> {
    let calls = record(&three_tool_calls()).journal;
    let tampered_tool_called =
        calls[3].replace(r#""tool":"add""#, &format!(r#""tool":"{TAMPERED_TOOL}""#));
    vec![
        rejected(
            "tool_called tool name changed",
            replaced(&calls, 3, &tampered_tool_called),
            "non_determinism",
            3,
        ),
        rejected(
            "tool_called tool name changed two entries before an unparseable one",
            replaced(&replaced(&calls, 3, &tampered_tool_called), 5, "{"),
            "non_determinism",
            3,
        ),
        rejected(
            "model_called seq field changed",
            replaced(&calls, 1, r#"{"seq":5,"type":"model_called","v":0}"#),
            "non_determinism",
            1,
        ),
        rejected(
            "tool_called the core does not produce",
            appended(
                &calls[..2],
                r#"{"call_id":"c9","seq":2,"tool":"add","type":"tool_called","v":0}"#,
            ),
            "non_determinism",
            2,
        ),
        rejected(
            "tool_returned for an effect that is not outstanding",
            appended(
                &calls,
                r#"{"effect":9,"output":1,"seq":6,"type":"tool_returned","v":0}"#,
            ),
            "non_determinism",
            6,
        ),
    ]
}

fn assert_rejected(cases: &[Rejected]) {
    for Rejected {
        case,
        journal,
        kind,
        seq,
    } in cases
    {
        let doc = resume(&mut Run::new(), journal);

        let error = &parsed(&doc)["error"];
        assert_eq!(error["kind"], *kind, "{case}: {doc}");
        assert_eq!(error["seq"], *seq, "{case}: {doc}");
        let message = error["message"].as_str().unwrap();
        assert!(
            message.contains(&format!("journal[{seq}]")),
            "{case}: {doc}"
        );
        assert!(!message.contains(TAMPERED_TOOL), "{case}: {doc}");
    }
}

fn cases_named(cases: Vec<Rejected>, names: &[&str]) -> Vec<Rejected> {
    let selected: Vec<Rejected> = cases
        .into_iter()
        .filter(|rejected| names.contains(&rejected.case))
        .collect();
    assert_eq!(selected.len(), names.len());
    selected
}

#[test]
fn empty_journal_is_invalid_journal() {
    assert_rejected(&cases_named(invalid_journals(), &["empty"]));
}

#[test]
fn first_entry_not_run_started_is_invalid_journal() {
    assert_rejected(&cases_named(
        invalid_journals(),
        &["first entry model_called"],
    ));
}

#[test]
fn unparseable_entry_is_invalid_journal_with_seq() {
    assert_rejected(&cases_named(
        invalid_journals(),
        &[
            "unparseable entry",
            "unknown entry type",
            "entry not an object",
            "effect entry missing a field",
        ],
    ));
}

#[test]
fn wrong_version_is_invalid_journal_with_seq() {
    assert_rejected(&cases_named(invalid_journals(), &["wrong version"]));
}

#[test]
fn lookahead_keeps_error_kind_and_seq() {
    assert_rejected(&cases_named(
        invalid_journals(),
        &["effect entry missing a field", "wrong version"],
    ));
    assert_rejected(&cases_named(
        divergent_journals(),
        &["tool_called tool name changed two entries before an unparseable one"],
    ));
}

#[test]
fn tampered_effect_entry_is_non_determinism_with_seq() {
    assert_rejected(&cases_named(
        divergent_journals(),
        &[
            "tool_called tool name changed",
            "model_called seq field changed",
        ],
    ));
}

#[test]
fn entry_core_does_not_produce_is_non_determinism() {
    assert_rejected(&cases_named(
        divergent_journals(),
        &[
            "tool_called the core does not produce",
            "tool_returned for an effect that is not outstanding",
        ],
    ));
}

#[test]
fn rejected_replay_input_keeps_the_reason_the_core_gave() {
    let calls = record(&three_tool_calls()).journal;
    let journal = appended(
        &calls,
        r#"{"effect":9,"output":1,"seq":6,"type":"tool_returned","v":0}"#,
    );

    let doc = resume(&mut Run::new(), &journal);

    let error = &parsed(&doc)["error"];
    assert_eq!(error["kind"], "non_determinism", "{doc}");
    assert_eq!(
        error["message"],
        "journal[6]: replay produces no entry here: effect: 9 is not an outstanding tool_call effect",
        "{doc}"
    );
}

fn managed_start() -> Value {
    let mut start = start();
    start["agent"]["model"] = json!("gpt-5.5");
    start["agent"]["runtime"] = json!({});
    start
}

fn decision_like(entry: &str, seq: u64, kind: &str, members: Value) -> String {
    let mut decision = members;
    decision["seq"] = json!(seq);
    decision["type"] = json!(kind);
    decision["v"] = parsed(entry)["v"].clone();
    decision.to_string()
}

fn renumbered(entry: &str, seq: u64) -> String {
    let mut entry = parsed(entry);
    entry["seq"] = json!(seq);
    entry.to_string()
}

#[test]
fn resume_adopts_the_gate_decision_the_journal_recorded() {
    let live = record(&[managed_start()]).journal;
    let [run_started, model_called] = live.as_slice() else {
        panic!("a managed start journals run_started and model_called, got {live:?}");
    };
    let stopped_at_the_gate = vec![
        run_started.clone(),
        decision_like(
            model_called,
            1,
            "run_stopped",
            json!({"reason": "context_too_large"}),
        ),
    ];
    let trimmed_at_the_gate = vec![
        run_started.clone(),
        decision_like(model_called, 1, "history_trimmed", json!({"dropped": 0})),
        renumbered(model_called, 2),
    ];

    let stopped = resume(&mut Run::new(), &stopped_at_the_gate);
    let trimmed = resume(&mut Run::new(), &trimmed_at_the_gate);

    assert_eq!(entries(&stopped), Vec::<String>::new());
    assert_eq!(status(&stopped), "stopped");
    assert_eq!(entries(&trimmed), Vec::<String>::new());
    assert_eq!(status(&trimmed), "running");
    assert_eq!(parsed(&trimmed)["ok"]["effects"][0]["seq"], 2, "{trimmed}");
}

const RETRY_MODEL_CALL: usize = 3;

#[test]
fn resume_adopts_the_retry_delay_the_journal_recorded() {
    let timed_out = json!({"type": "model_result", "effect": 1, "failure": "timeout", "random": 0});
    let mut journal = record(&[managed_start(), timed_out]).journal;
    let mut retry = parsed(&journal[RETRY_MODEL_CALL]);
    let delay_ms = retry["delay_ms"].as_u64().unwrap();
    retry["delay_ms"] = json!(delay_ms + 1);
    journal[RETRY_MODEL_CALL] = retry.to_string();

    let resumed = resume(&mut Run::new(), &journal);

    assert_eq!(entries(&resumed), Vec::<String>::new(), "{resumed}");
    assert_eq!(status(&resumed), "running");
    assert_eq!(
        parsed(&resumed)["ok"]["effects"][0]["seq"],
        json!(RETRY_MODEL_CALL),
        "{resumed}"
    );
}

#[test]
fn failed_resume_leaves_run_fresh() {
    let valid = record(&three_tool_calls()).journal;
    let expected_resume = resume(&mut Run::new(), &valid);
    let expected_start = Run::new().handle_json(&bytes(&start()));
    assert!(
        expected_resume.starts_with(r#"{"ok":"#),
        "{expected_resume}"
    );

    for Rejected { case, journal, .. } in invalid_journals().into_iter().chain(divergent_journals())
    {
        let mut resumed = Run::new();
        let mut started = Run::new();
        let first_rejection = resume(&mut resumed, &journal);
        let second_rejection = resume(&mut started, &journal);

        let after_resume = resume(&mut resumed, &valid);
        let after_start = started.handle_json(&bytes(&start()));

        assert!(first_rejection.starts_with(r#"{"error":"#), "{case}");
        assert!(second_rejection.starts_with(r#"{"error":"#), "{case}");
        assert_eq!(after_resume, expected_resume, "{case}");
        assert_eq!(after_start, expected_start, "{case}");
    }
}
