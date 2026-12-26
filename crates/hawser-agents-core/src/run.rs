use std::collections::{BTreeMap, VecDeque};

use serde_json::json;

use crate::adopt::{self, Gate};
use crate::canonical::{self, Canonical};
use crate::closing::{
    ALREADY_CLOSING, ALREADY_FINISHED, Closing, ClosingEffect, Stopping, Terminal,
};
use crate::codec::stream::{StreamDecoder, StreamItem};
use crate::codec::{
    self, Class, Decoded, Failure, RequestView, Stop, Usage, neutral, sanitize_text,
};
use crate::genai;
use crate::history::{self, Dropped, History, Message, Piece};
use crate::journal::{self, Caller, Decision, Decisions, Entry, ModelCall, Recorded};
use crate::memory;
use crate::permissions;
use crate::policy::{self, Footprint, Next, Position, Ratio, Reason, StopReason, Trim, Used};
use crate::protocol::{
    self, Agent, AgentStart, Approval, ChildOutcome, ChildResult, ChildStatus, Close, CoreError,
    ErrorKind, Input, JOURNAL_V1, MemoryOp, Mode, ModelFailure, ModelHttp, ModelResult,
    ModelStream, ModelStreamEnd, Path, RedactionFailed, Route, SeedTurn, Session, Spent, Start,
    StartBody, StreamEvent, ToolOutcome, ToolResult, ToolSpec, input_type, invalid_input,
    not_outstanding, require_v1, unexpected,
};
use crate::redact::{self, JsonStreamRedactor, Pointer, Secrets, StreamRedactor};
use crate::runtime::{ChainEntry, Runtime, check_depth};
use crate::step::{CHILD_RUN, Step, StepBuilder, ToolEffect, effect_key};
use crate::tool_check::{INVALID_TOOL_ARGUMENTS, ToolCheck, Verdict, tool_verdict};
use crate::tree::{self, Child, ChildStart, Lineage, Tree};
use crate::workflow::{WorkflowInput, WorkflowRun};

const BLANK_CHILD_INPUT: &str = "input must not be blank";
const HANDOFF_NOT_SOLE_CALL: &str = "handoff must be the only tool call";
const HANDOFF: &str = "handoff";
const HANDOFF_ACCEPTS_REFUSED_ONLY: &str =
    "status: a handoff child_run accepts child_created or a refused child_result";
const NOTHING_USED: Used = Used {
    steps: 0,
    model_calls: 0,
    tokens: 0,
};
const UNKNOWN_TOOL_REPLY: &str = "Unknown tool";
const TOOL_CALL_DENIED: &str = "Tool call denied";
const TOOL_CALL_NOT_PERMITTED: &str = "Tool call not permitted";
pub(crate) const TOOL_INTERRUPTED: &str = "Tool call interrupted: the run stopped before its result was recorded. This tool runs at most once, so it was not run again and may or may not have taken effect.";
const MODEL_CALL: &str = "model_call";
const REQUIRES_RUNTIME: &str = "requires agent.runtime";
const RUNTIME_MEMBERS_ONLY: &str =
    "runtime doc members are produced only for a run with agent.runtime";
const NOT_HALTED: &str = "continue: the run is not suspended by a model failure";
const NOT_STREAMED: &str = "the session does not stream model calls";
const REPLAY_PRODUCES_NO_ENTRY: &str = "replay produces no entry here";
const REPLAY_PRODUCES_A_DIFFERENT_ENTRY: &str = "replay produces a different entry";
const VERSION_CHANGES: &str = "v: differs from the run_started entry";
const IN_FLIGHT_VERSION_0: &str =
    r#"v: a version 0 run that has not finished cannot resume as "v":1"#;
const CHAIN_HEAD: Position = Position {
    model: 0,
    retries: 0,
};

#[derive(Default)]
pub struct State {
    run: Option<RunKind>,
}

enum RunKind {
    Agent(Box<Started>),
    Workflow(Box<WorkflowRun>),
}

pub(crate) struct Origin {
    pub(crate) version: u64,
    pub(crate) tenant: Option<String>,
    pub(crate) run_id: String,
    pub(crate) agents_json: Option<Canonical>,
    pub(crate) tree: Tree,
    pub(crate) session: Session,
}

struct Started {
    version: u64,
    tenant: Option<String>,
    run_id: String,
    input: String,
    agent: AgentConfig,
    history: History,
    next_seq: u64,
    phase: Phase,
    managed: Option<Box<Managed>>,
    secrets: Secrets,
    capture_content: bool,
    stream: bool,
    lineage: Option<Lineage>,
    tree: Tree,
}

struct AgentConfig {
    spec: Agent,
    instructions: Canonical,
    model: Canonical,
    offered: Vec<usize>,
    offered_tools: Canonical,
    index_by_tool: BTreeMap<String, usize>,
}

struct Managed {
    runtime: Runtime,
    checks: BTreeMap<String, ToolCheck>,
    fixed_bytes: u64,
    position: Position,
    delay_ms: Option<u64>,
    request_bytes: u64,
    ratios: Vec<Ratio>,
    overflows: u64,
    steps: u64,
    model_calls: u64,
    input_tokens: u64,
    output_tokens: u64,
    dispatched: BTreeMap<String, u64>,
    spent_by_children: Used,
}

enum Phase {
    AwaitingModel {
        effect: u64,
        stream: Option<Box<Streaming>>,
    },
    AwaitingTools {
        slots: Vec<Slot>,
    },
    Completed,
    Halted {
        reason: Reason,
        failure: FailureReport,
    },
    Stopped {
        reason: StopReason,
    },
    Closing(Closing<Slot>),
    HandedOff {
        to: String,
    },
}

struct FailureReport {
    status: Option<u16>,
    code: Option<String>,
    text: Option<String>,
}

impl FailureReport {
    fn json(&self) -> Canonical {
        let code = self.code.as_deref().map(canonical::string);
        let status = self.status.map(|status| status.to_string());
        let text = self.text.as_deref().map(canonical::string);
        canonical::sparse_object(&[
            ("code", code.as_ref().map(Canonical::as_str)),
            ("status", status.as_deref()),
            ("text", text.as_ref().map(Canonical::as_str)),
        ])
    }
}

struct Streaming {
    decoder: StreamDecoder,
    text: StreamRedactor,
    calls: BTreeMap<u32, JsonStreamRedactor>,
}

impl Streaming {
    fn new(entry: &ChainEntry) -> Streaming {
        Streaming {
            decoder: StreamDecoder::new(entry),
            text: StreamRedactor::default(),
            calls: BTreeMap::new(),
        }
    }

    fn push(&mut self, secrets: &Secrets, events: &[StreamEvent]) -> Vec<StreamItem> {
        let mut items = Vec::new();
        for event in events {
            for item in self.decoder.push(&event.event, &event.data) {
                self.redact(secrets, item, &mut items);
            }
        }
        items
    }

    fn redact(&mut self, secrets: &Secrets, item: StreamItem, items: &mut Vec<StreamItem>) {
        match item {
            StreamItem::Text(text) => push_text(items, self.text.push(secrets, &text)),
            StreamItem::ToolCallStart {
                index,
                call_id,
                name,
            } => {
                let already_open = self.calls.insert(index, JsonStreamRedactor::default());
                assert!(
                    already_open.is_none(),
                    "stream item tool_call_start for call {index} that is already open"
                );
                items.push(StreamItem::ToolCallStart {
                    index,
                    call_id: redact::redact_string(secrets, call_id),
                    name: redact::redact_string(secrets, name),
                });
            }
            StreamItem::ToolCallDelta { index, arguments } => {
                let call = self.calls.get_mut(&index).unwrap_or_else(|| {
                    panic!("stream item tool_call_delta for call {index} without an open call")
                });
                push_arguments(items, index, call.push(secrets, &arguments));
            }
            StreamItem::ToolCallEnd { index } => {
                let call = self.calls.remove(&index).unwrap_or_else(|| {
                    panic!("stream item tool_call_end for call {index} without an open call")
                });
                close_call(items, index, call.finish(secrets));
            }
        }
    }

    fn tail(self, secrets: &Secrets) -> Vec<StreamItem> {
        let mut items = Vec::new();
        push_text(&mut items, self.text.finish(secrets));
        for (index, call) in self.calls {
            close_call(&mut items, index, call.finish(secrets));
        }
        items
    }
}

fn push_text(items: &mut Vec<StreamItem>, text: String) {
    if text.is_empty() {
        return;
    }
    match items.last_mut() {
        Some(StreamItem::Text(merged)) => merged.push_str(&text),
        _ => items.push(StreamItem::Text(text)),
    }
}

fn push_arguments(items: &mut Vec<StreamItem>, index: u32, arguments: String) {
    if !arguments.is_empty() {
        items.push(StreamItem::ToolCallDelta { index, arguments });
    }
}

fn close_call(items: &mut Vec<StreamItem>, index: u32, held_arguments: String) {
    push_arguments(items, index, held_arguments);
    items.push(StreamItem::ToolCallEnd { index });
}

struct Slot {
    call_id: String,
    tool: String,
    arguments: Canonical,
    progress: SlotProgress,
}

enum SlotProgress {
    Outstanding { effect: u64, kind: ToolEffect },
    Queued { responded: u64 },
    ChildSuspended { effect: u64 },
    Resolved { message: Message },
}

enum Fit {
    Fits,
    Trimmed(Option<Dropped>),
    TooLarge,
}

pub enum Accepted {
    Start {
        start: Box<Start>,
        secrets: Secrets,
    },
    Resumed {
        state: Box<State>,
        step: Step,
    },
    Responded(Responded),
    Failed {
        failed: ModelFailure,
        text: Option<String>,
    },
    Streamed(ModelStream),
    Continue,
    Close(Close),
    ToolResult {
        slot: usize,
        result: ToolResult,
    },
    RedactionFailed {
        slot: usize,
        failed: RedactionFailed,
    },
    Approval {
        slot: usize,
        approval: Approval,
    },
    ChildResult {
        child: usize,
        result: ChildResult,
    },
    ChildCreated {
        slot: usize,
        effect: u64,
    },
    Workflow(WorkflowInput),
}

pub struct Responded {
    effect: u64,
    content_json: Canonical,
    parts: Vec<Piece>,
    stop: Option<Stop>,
    usage: Option<Usage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Running,
    Suspended,
    Completed,
    Stopped,
}

impl Status {
    pub fn wire_name(self) -> &'static str {
        match self {
            Status::Running => "running",
            Status::Suspended => "suspended",
            Status::Completed => "completed",
            Status::Stopped => "stopped",
        }
    }
}

pub fn validate(state: &State, input: Input) -> Result<Accepted, CoreError> {
    let Some(kind) = &state.run else {
        return match input {
            Input::Start(mut start) => {
                let secrets = Secrets::new(std::mem::take(&mut start.session.secrets));
                let start = Box::new(redact::live_start(&secrets, *start)?);
                Ok(Accepted::Start { start, secrets })
            }
            Input::Resume(resume) => {
                let (mut state, step) = replay(&resume.journal)?;
                if !continues_as(&state, resume.version) {
                    return Err(CoreError {
                        kind: ErrorKind::JournalIncompatible,
                        message: IN_FLIGHT_VERSION_0.to_owned(),
                        seq: None,
                    });
                }
                state.adopt(resume.session);
                Ok(Accepted::Resumed {
                    state: Box::new(state),
                    step,
                })
            }
            other => Err(unexpected(format!(
                "{}: the run has not started",
                input_type(&other)
            ))),
        };
    };
    if matches!(input, Input::Start(_) | Input::Resume(_)) {
        return Err(unexpected(format!(
            "{}: the run has already started",
            input_type(&input)
        )));
    }
    let run = match kind {
        RunKind::Agent(run) => run,
        RunKind::Workflow(workflow) => return workflow.validate(input).map(Accepted::Workflow),
    };
    match input {
        Input::Start(_) | Input::Resume(_) => {
            unreachable!("a started run rejects start and resume before its machine sees them")
        }
        Input::ModelResult(result) => {
            run.expect_model_call(result.effect)?;
            Ok(Accepted::Responded(Responded::from(result)))
        }
        Input::ModelReply(reply) => {
            let field = if reply.stop.is_some() {
                "response.stop"
            } else {
                "response.usage"
            };
            run.managed(field)?;
            run.expect_model_call(reply.result.effect)?;
            Ok(Accepted::Responded(Responded {
                stop: reply.stop,
                usage: reply.usage,
                ..Responded::from(reply.result)
            }))
        }
        Input::ModelHttp(http) => {
            let managed = run.managed("http")?;
            run.expect_model_call(http.effect)?;
            let decoded = managed.decode(&http);
            Ok(managed.accept(http.effect, http.random, decoded, &run.secrets))
        }
        Input::ModelStream(stream) => {
            run.expect_streamed_call(stream.effect, "type")?;
            Ok(Accepted::Streamed(stream))
        }
        Input::ModelStreamEnd(end) => {
            let managed = run.expect_streamed_call(end.effect, "stream_end")?;
            let decoded = run.stream_decoded(managed, &end);
            Ok(managed.accept(end.effect, end.random, decoded, &run.secrets))
        }
        Input::ModelFailure(failed) => {
            run.managed("failure")?;
            run.expect_model_call(failed.effect)?;
            Ok(Accepted::Failed { failed, text: None })
        }
        Input::Continue => match run.phase {
            Phase::Halted { .. } => Ok(Accepted::Continue),
            _ => Err(unexpected(NOT_HALTED.to_owned())),
        },
        Input::Close(close) => {
            require_v1(run.version, &Path::Root.key("type"))?;
            match run.phase {
                Phase::Completed | Phase::Stopped { .. } | Phase::HandedOff { .. } => {
                    Err(unexpected(ALREADY_FINISHED.to_owned()))
                }
                Phase::Closing(_) => Err(unexpected(ALREADY_CLOSING.to_owned())),
                Phase::AwaitingModel { .. }
                | Phase::AwaitingTools { .. }
                | Phase::Halted { .. } => Ok(Accepted::Close(close)),
            }
        }
        Input::ToolResult(result) => {
            let slot = run.outstanding_slot(result.effect, ToolEffect::ToolCall)?;
            if run.managed.is_some()
                && let ToolOutcome::Output(output) = &result.outcome
            {
                check_depth(output.depth(), &Path::Root.key("output"))?;
            }
            Ok(Accepted::ToolResult { slot, result })
        }
        Input::ToolInterrupted(effect) => {
            require_v1(run.version, &Path::Root.key("type"))?;
            let slot = run.outstanding_slot(effect, ToolEffect::Interrupted)?;
            Ok(Accepted::ToolResult {
                slot,
                result: interrupted_result(effect),
            })
        }
        Input::RedactionFailed(failed) => {
            require_v1(run.version, &Path::Root.key("type"))?;
            let slot = run.outstanding_slot(failed.effect, ToolEffect::ToolCall)?;
            Ok(Accepted::RedactionFailed { slot, failed })
        }
        Input::Approval(approval) => {
            if approval.actor.is_some() {
                require_v1(run.version, &Path::Root.key("actor"))?;
            }
            let slot = run.outstanding_slot(approval.effect, ToolEffect::ApprovalRequest)?;
            Ok(Accepted::Approval { slot, approval })
        }
        Input::ChildResult(result) => {
            let child = run.live_child(result.effect)?;
            let handoff_reports_more_than_refusal = run.awaits_handoff(result.effect)
                && result.outcome.status() != ChildStatus::Refused;
            if handoff_reports_more_than_refusal {
                return Err(unexpected(HANDOFF_ACCEPTS_REFUSED_ONLY.to_owned()));
            }
            Ok(Accepted::ChildResult { child, result })
        }
        Input::ChildCreated(created) => {
            if !run.awaits_handoff(created.effect) {
                return Err(not_outstanding(created.effect, HANDOFF));
            }
            let slot = run.outstanding_slot(created.effect, ToolEffect::ChildRun)?;
            Ok(Accepted::ChildCreated {
                slot,
                effect: created.effect,
            })
        }
    }
}

pub fn apply(state: &mut State, accepted: Accepted, recorded: Decisions<'_>) -> Step {
    match accepted {
        Accepted::Start { start, secrets } => {
            let (kind, step) = begin(*start, secrets, recorded);
            state.run = Some(kind);
            step
        }
        Accepted::Workflow(input) => state.workflow_mut().apply(input),
        Accepted::Resumed {
            state: resumed,
            step,
        } => {
            *state = *resumed;
            step
        }
        Accepted::Responded(reply) => state
            .started_mut()
            .end_model_call(|run| run.respond(reply, recorded)),
        Accepted::Failed { failed, text } => state
            .started_mut()
            .end_model_call(|run| run.fail(failed, text, recorded)),
        Accepted::Streamed(stream) => state.started_mut().stream(&stream),
        Accepted::Continue => state.started_mut().continue_from_chain_head(recorded),
        Accepted::Close(close) => state
            .started_mut()
            .end_model_call(|run| run.close(close, recorded)),
        Accepted::ToolResult { slot, result } => state
            .started_mut()
            .record_tool_result(slot, result, recorded),
        Accepted::RedactionFailed { slot, failed } => state
            .started_mut()
            .stop_on_failed_redaction(slot, &failed, recorded),
        Accepted::Approval { slot, approval } => state
            .started_mut()
            .record_approval(slot, approval, recorded),
        Accepted::ChildResult { child, result } => state
            .started_mut()
            .record_child_result(child, result, recorded),
        Accepted::ChildCreated { slot, effect } => {
            state.started_mut().hand_off(slot, effect, recorded)
        }
    }
}

pub fn status(state: &State) -> Status {
    let run = match state.kind() {
        RunKind::Agent(run) => run,
        RunKind::Workflow(workflow) => return workflow.status(),
    };
    match &run.phase {
        Phase::AwaitingModel { .. } => Status::Running,
        Phase::AwaitingTools { slots } => {
            if slots.iter().any(Slot::runs) {
                Status::Running
            } else {
                Status::Suspended
            }
        }
        Phase::Completed | Phase::HandedOff { .. } => Status::Completed,
        Phase::Halted { .. } => Status::Suspended,
        Phase::Stopped { .. } => Status::Stopped,
        Phase::Closing(_) => Status::Running,
    }
}

pub fn is_managed(state: &State) -> bool {
    match state.kind() {
        RunKind::Agent(run) => run.managed.is_some(),
        RunKind::Workflow(_) => true,
    }
}

pub fn providers(state: &State) -> Canonical {
    let chain = match state.kind() {
        RunKind::Agent(run) => run.managed_ref().runtime.chain.as_slice(),
        RunKind::Workflow(_) => &[],
    };
    let mut providers: Vec<Canonical> = Vec::new();
    for entry in chain {
        let provider = canonical::string(entry.provider.wire_name());
        if !providers.contains(&provider) {
            providers.push(provider);
        }
    }
    canonical::array_of(&providers)
}

pub fn result(state: &State) -> Canonical {
    let run = match state.kind() {
        RunKind::Agent(run) => run,
        RunKind::Workflow(workflow) => return workflow.result(),
    };
    let managed = run.managed_ref();
    let output = match &run.phase {
        Phase::Completed => Some(canonical::string(&run.final_output())),
        _ => None,
    };
    let reason = match &run.phase {
        Phase::Halted { reason, .. } => Some(canonical::string(reason.wire_name())),
        Phase::Stopped { reason } => Some(canonical::string(reason.wire_name())),
        _ => None,
    };
    let failure = match &run.phase {
        Phase::Halted { failure, .. } => Some(failure.json()),
        _ => None,
    };
    let input_tokens = managed.input_tokens.to_string();
    let output_tokens = managed.output_tokens.to_string();
    let usage = canonical::object(&[
        ("input_tokens", input_tokens.as_str()),
        ("output_tokens", output_tokens.as_str()),
    ]);
    let children = run.tree.children_json();
    let handed_off_to = match &run.phase {
        Phase::HandedOff { to } => Some(canonical::strings(std::slice::from_ref(to))),
        _ => None,
    };
    let spent = run.lineage.as_ref().map(|_| managed.spent_json());
    canonical::sparse_object(&[
        ("children", children.as_ref().map(Canonical::as_str)),
        ("failure", failure.as_ref().map(Canonical::as_str)),
        (
            "handed_off_to",
            handed_off_to.as_ref().map(Canonical::as_str),
        ),
        ("output", output.as_ref().map(Canonical::as_str)),
        ("reason", reason.as_ref().map(Canonical::as_str)),
        ("spent", spent.as_ref().map(Canonical::as_str)),
        ("usage", Some(usage.as_str())),
    ])
}

pub fn effect_json(state: &State, seq: u64) -> Canonical {
    let run = match state.kind() {
        RunKind::Agent(run) => run,
        RunKind::Workflow(workflow) => return workflow.effect_json(seq),
    };
    let key_text = effect_key(run.tenant.as_deref(), &run.run_id, seq);
    let key = canonical::string(&key_text);
    let seq_text = seq.to_string();
    match &run.phase {
        Phase::AwaitingModel { effect, .. } if *effect == seq => match &run.managed {
            None => canonical::object(&[
                ("key", key.as_str()),
                (
                    "request",
                    canonical::string(&run.neutral_request()).as_str(),
                ),
                ("seq", seq_text.as_str()),
                ("type", canonical::string(MODEL_CALL).as_str()),
            ]),
            Some(managed) => run.provider_call_json(managed, &key, &seq_text),
        },
        Phase::AwaitingTools { slots } => {
            let (slot, kind) = slots
                .iter()
                .find_map(|slot| match slot.effect() {
                    Some((effect, kind)) if effect == seq => Some((slot, kind)),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("effect {seq} is not outstanding"));
            if kind == ToolEffect::ChildRun {
                return run.child_run_json(slot, seq, &key);
            }
            let (mcp, memory) = match (kind, &run.managed) {
                (ToolEffect::ToolCall, Some(managed)) => (
                    managed.mcp_json(&slot.tool, &slot.arguments),
                    run.memory_json(&slot.tool, &slot.arguments, &key_text),
                ),
                _ => (None, None),
            };
            canonical::sparse_object(&[
                ("arguments", Some(slot.arguments.as_str())),
                ("call_id", Some(canonical::string(&slot.call_id).as_str())),
                ("key", Some(key.as_str())),
                ("mcp", mcp.as_ref().map(Canonical::as_str)),
                ("memory", memory.as_ref().map(Canonical::as_str)),
                ("seq", Some(seq_text.as_str())),
                ("tool", Some(canonical::string(&slot.tool).as_str())),
                ("type", Some(canonical::string(kind.wire_name()).as_str())),
            ])
        }
        Phase::Closing(closing) => match closing.effect(&run.tree, seq) {
            ClosingEffect::Child(slot) => run.child_run_json(slot, seq, &key),
            ClosingEffect::CloseChild(close) => close,
        },
        Phase::AwaitingModel { .. }
        | Phase::Completed
        | Phase::Halted { .. }
        | Phase::Stopped { .. }
        | Phase::HandedOff { .. } => {
            panic!("effect {seq} is not outstanding")
        }
    }
}

fn replay(journal: &[String]) -> Result<(State, Step), CoreError> {
    if journal.is_empty() {
        return Err(journal::invalid_journal(
            0,
            "a run_started entry is required",
        ));
    }
    let mut state = State::default();
    let mut produced = VecDeque::new();
    let mut journal_version = None;
    let mut entries = (0..)
        .zip(journal)
        .map(|(seq, text)| (seq, text.as_str(), journal::parse_entry(text, seq)))
        .peekable();
    while let Some((seq, text, parsed)) = entries.next() {
        let journal::Versioned { version, recorded } = parsed?;
        if seq == 0 && !recorded.is_run_started() {
            return Err(journal::invalid_journal(
                0,
                "type: the first entry must be run_started",
            ));
        }
        if *journal_version.get_or_insert(version) != version {
            return Err(journal::invalid_journal(seq, VERSION_CHANGES));
        }
        let mut decided = Vec::new();
        if produced.is_empty() {
            let Recorded::Input(input) = recorded else {
                return Err(journal::non_determinism(seq, REPLAY_PRODUCES_NO_ENTRY));
            };
            let accepted = validate(&state, *input).map_err(|rejected| {
                journal::non_determinism(
                    seq,
                    &format!("{REPLAY_PRODUCES_NO_ENTRY}: {}", rejected.message),
                )
            })?;
            let mut decisions = Vec::new();
            while let Some((seq, text, decision)) =
                entries.next_if_map(|entry| decision_in_version(entry, version))
            {
                decisions.push(decision);
                decided.push((seq, text));
            }
            let recorded = Decisions::starting_at(seq + 1, &decisions);
            let step = apply(&mut state, accepted, recorded);
            produced.extend(step.entries.into_iter().zip(step.events));
        }
        let (replayed, _) = produced
            .pop_front()
            .expect("an applied input produces its own entry first");
        same_entry(&replayed, text, seq)?;
        for (seq, text) in decided {
            let Some((replayed, _)) = produced.pop_front() else {
                return Err(journal::non_determinism(seq, REPLAY_PRODUCES_NO_ENTRY));
            };
            same_entry(&replayed, text, seq)?;
        }
    }
    state.interrupt_journaled_calls(journal.len() as u64);
    let effects = match state.kind() {
        RunKind::Agent(run) => run.outstanding_effects(),
        RunKind::Workflow(workflow) => workflow.outstanding_effects(),
    };
    let (entries, events) = produced.into_iter().unzip();
    let step = Step {
        entries,
        events,
        effects,
        stream: Vec::new(),
    };
    Ok((state, step))
}

type Parsed<'j> = (u64, &'j str, Result<journal::Versioned, CoreError>);

fn decision_in_version(
    entry: Parsed<'_>,
    journal_version: u64,
) -> Result<(u64, &str, Decision), Parsed<'_>> {
    match entry {
        (
            seq,
            text,
            Ok(journal::Versioned {
                version,
                recorded: Recorded::Decision(decision),
            }),
        ) if version == journal_version => Ok((seq, text, decision)),
        other => Err(other),
    }
}

fn same_entry(replayed: &Canonical, text: &str, seq: u64) -> Result<(), CoreError> {
    if replayed.as_str() == text {
        Ok(())
    } else {
        Err(journal::non_determinism(
            seq,
            REPLAY_PRODUCES_A_DIFFERENT_ENTRY,
        ))
    }
}

fn continues_as(replayed: &State, resume_version: u64) -> bool {
    let finished = matches!(status(replayed), Status::Completed | Status::Stopped);
    let journal_version = match replayed.kind() {
        RunKind::Agent(run) => run.version,
        RunKind::Workflow(workflow) => workflow.version(),
    };
    resume_version < JOURNAL_V1 || journal_version >= JOURNAL_V1 || finished
}

fn begin(start: Start, secrets: Secrets, recorded: Decisions<'_>) -> (RunKind, Step) {
    let members = start
        .agents_json
        .as_ref()
        .map(|journaled| tree::members(&start.agents, &start.agent_budgets, journaled))
        .unwrap_or_default();
    let origin = Origin {
        version: start.version,
        tenant: start.tenant,
        run_id: start.run_id,
        agents_json: start.agents_json,
        tree: Tree::new(members, start.memory_namespace),
        session: start.session,
    };
    match start.body {
        StartBody::Agent(body) => {
            let (started, step) = Started::begin(origin, *body, secrets, recorded);
            (RunKind::Agent(Box::new(started)), step)
        }
        StartBody::Workflow(body) => {
            let (workflow, step) = WorkflowRun::begin(origin, *body, secrets);
            (RunKind::Workflow(Box::new(workflow)), step)
        }
    }
}

impl State {
    pub(crate) fn secrets(&self) -> Option<&Secrets> {
        self.run.as_ref().map(|kind| match kind {
            RunKind::Agent(run) => &run.secrets,
            RunKind::Workflow(workflow) => workflow.secrets(),
        })
    }

    pub(crate) fn marks(&self, tool_call: u64) -> &[Pointer] {
        let run = match &self.run {
            None => return &[],
            Some(RunKind::Workflow(workflow)) => return workflow.marks(tool_call),
            Some(RunKind::Agent(run)) => run,
        };
        let Phase::AwaitingTools { slots } = &run.phase else {
            return &[];
        };
        slots
            .iter()
            .find(|slot| slot.awaits(tool_call, ToolEffect::ToolCall))
            .and_then(|slot| run.agent.tool(&slot.tool))
            .map_or(&[], |tool| tool.redact.as_slice())
    }

    fn kind(&self) -> &RunKind {
        self.run
            .as_ref()
            .expect("a run is started before its state is read")
    }

    fn interrupt_journaled_calls(&mut self, journal_len: u64) {
        match self.run.as_mut() {
            Some(RunKind::Agent(run)) => run.interrupt_journaled_calls(journal_len),
            Some(RunKind::Workflow(workflow)) => workflow.interrupt_journaled_calls(journal_len),
            None => panic!("a replayed journal starts a run"),
        }
    }

    fn adopt(&mut self, session: Session) {
        match self.run.as_mut() {
            Some(RunKind::Agent(run)) => run.adopt(session),
            Some(RunKind::Workflow(workflow)) => workflow.adopt(session),
            None => panic!("a replayed journal starts a run"),
        }
    }

    fn started_mut(&mut self) -> &mut Started {
        match self.run.as_mut() {
            Some(RunKind::Agent(run)) => run,
            _ => panic!("an agent input applies to a started agent run"),
        }
    }

    fn workflow_mut(&mut self) -> &mut WorkflowRun {
        match self.run.as_mut() {
            Some(RunKind::Workflow(workflow)) => workflow,
            _ => panic!("a workflow input applies to a started workflow run"),
        }
    }
}

impl From<ModelResult> for Responded {
    fn from(result: ModelResult) -> Responded {
        Responded {
            effect: result.effect,
            content_json: result.content_json,
            parts: result.parts.into_iter().map(Piece::from).collect(),
            stop: None,
            usage: None,
        }
    }
}

impl Started {
    fn begin(
        origin: Origin,
        start: AgentStart,
        secrets: Secrets,
        recorded: Decisions<'_>,
    ) -> (Started, Step) {
        let mut step =
            StepBuilder::new(0, origin.version, origin.session.capture_content, recorded);
        let run_started = step.entry(Entry::RunStarted {
            agent: &start.agent_json,
            agents: origin.agents_json.as_ref(),
            lineage: start.lineage.as_ref(),
            memory_namespace: origin.tree.memory_namespace.as_deref(),
            input: &start.input,
            seed: start.seed.as_deref(),
            run_id: &origin.run_id,
            tenant: origin.tenant.as_deref(),
        });
        let agent = AgentConfig::of(start.agent);
        let mut managed = start.runtime.map(|mut runtime| {
            if let Some(lineage) = &start.lineage {
                runtime.budgets = lineage.budget.cap(&runtime.budgets);
            }
            Box::new(Managed::new(*runtime, &agent))
        });
        let mut history = History::default();
        match start.seed {
            None => history.push(Message::user(start.input.clone(), run_started)),
            Some(seed) => {
                for turn in seed {
                    history.push(Message::seeded(turn, run_started));
                }
            }
        }
        let phase = next_model_call(
            managed.as_deref_mut(),
            &mut history,
            &mut step,
            CHAIN_HEAD,
            None,
        );
        let mut started = Started {
            version: origin.version,
            tenant: origin.tenant,
            run_id: origin.run_id,
            input: start.input,
            agent,
            history,
            next_seq: 0,
            phase,
            managed,
            secrets,
            capture_content: origin.session.capture_content,
            stream: origin.session.stream,
            lineage: start.lineage,
            tree: origin.tree,
        };
        let step = step.finish(&mut started.next_seq);
        (started, step)
    }

    fn adopt(&mut self, session: Session) {
        self.secrets = Secrets::new(session.secrets);
        self.capture_content = session.capture_content;
        self.stream = session.stream;
    }

    fn step<'r>(&self, recorded: Decisions<'r>) -> StepBuilder<'r> {
        StepBuilder::new(self.next_seq, self.version, self.capture_content, recorded)
    }

    fn managed(&self, field: &'static str) -> Result<&Managed, CoreError> {
        self.managed
            .as_deref()
            .ok_or_else(|| invalid_input(&Path::Root.key(field), REQUIRES_RUNTIME))
    }

    fn managed_ref(&self) -> &Managed {
        self.managed.as_deref().expect(RUNTIME_MEMBERS_ONLY)
    }

    fn expect_model_call(&self, effect: u64) -> Result<(), CoreError> {
        match self.phase {
            Phase::AwaitingModel {
                effect: outstanding,
                ..
            } if outstanding == effect => Ok(()),
            _ => Err(not_outstanding(effect, MODEL_CALL)),
        }
    }

    fn expect_streamed_call(
        &self,
        effect: u64,
        field: &'static str,
    ) -> Result<&Managed, CoreError> {
        require_v1(self.version, &Path::Root.key(field))?;
        let managed = self.managed(field)?;
        self.expect_model_call(effect)?;
        if !self.stream {
            return Err(unexpected(format!("{field}: {NOT_STREAMED}")));
        }
        Ok(managed)
    }

    fn stream_decoded(&self, managed: &Managed, end: &ModelStreamEnd) -> Decoded {
        let finish = |decoder: &StreamDecoder| decoder.finish(end.status, &end.headers, end.now_ms);
        match &self.phase {
            Phase::AwaitingModel {
                stream: Some(streaming),
                ..
            } => finish(&streaming.decoder),
            _ => finish(&StreamDecoder::new(managed.entry())),
        }
    }

    fn stream(&mut self, input: &ModelStream) -> Step {
        let Phase::AwaitingModel { stream, .. } = &mut self.phase else {
            unreachable!("validate accepts model_stream only while its model call is outstanding");
        };
        let streaming = stream.get_or_insert_with(|| {
            let managed = self.managed.as_deref().expect(RUNTIME_MEMBERS_ONLY);
            Box::new(Streaming::new(managed.entry()))
        });
        Step {
            entries: Vec::new(),
            events: Vec::new(),
            effects: Vec::new(),
            stream: streaming.push(&self.secrets, &input.events),
        }
    }

    fn end_model_call(&mut self, end: impl FnOnce(&mut Started) -> Step) -> Step {
        let tail = self.take_stream_tail();
        let mut step = end(self);
        step.stream = tail;
        step
    }

    fn take_stream_tail(&mut self) -> Vec<StreamItem> {
        let Phase::AwaitingModel { stream, .. } = &mut self.phase else {
            return Vec::new();
        };
        stream
            .take()
            .map_or_else(Vec::new, |streaming| streaming.tail(&self.secrets))
    }

    fn neutral_request(&self) -> String {
        neutral::request(
            &self.agent.instructions,
            &self.agent.model,
            &self.agent.offered_tools,
            self.history.messages(),
        )
    }

    fn provider_call_json(&self, managed: &Managed, key: &Canonical, seq: &str) -> Canonical {
        let entry = managed.entry();
        let offered_tools = self.agent.offered_specs();
        let messages = self.history.messages();
        let request = codec::encode(&RequestView {
            entry,
            instructions: &self.agent.spec.instructions,
            tools: &offered_tools,
            messages,
            stream: self.stream,
        });
        let gen_ai_input = self
            .capture_content
            .then(|| genai::input_messages(messages));
        let gen_ai_tools = self
            .capture_content
            .then(|| genai::tool_definitions(&offered_tools));
        let header_values: Vec<Canonical> = codec::headers(entry)
            .iter()
            .map(|(_, value)| canonical::string(value))
            .collect();
        let headers: Vec<(&'static str, &str)> = codec::headers(entry)
            .iter()
            .zip(&header_values)
            .map(|(&(name, _), value)| (name, value.as_str()))
            .collect();
        let http = canonical::sparse_object(&[
            ("headers", Some(canonical::object(&headers).as_str())),
            (
                "path",
                Some(canonical::string(&codec::path(entry, self.stream)).as_str()),
            ),
            ("stream", self.stream.then_some("true")),
        ]);
        let attempt = managed.position.retries.to_string();
        let delay_ms = managed.delay_ms.map(|delay_ms| delay_ms.to_string());
        canonical::sparse_object(&[
            ("attempt", Some(attempt.as_str())),
            ("delay_ms", delay_ms.as_deref()),
            ("gen_ai_input", gen_ai_input.as_ref().map(Canonical::as_str)),
            ("gen_ai_tools", gen_ai_tools.as_ref().map(Canonical::as_str)),
            ("http", Some(http.as_str())),
            ("key", Some(key.as_str())),
            ("model", Some(canonical::string(&entry.model).as_str())),
            (
                "provider",
                Some(canonical::string(entry.provider.wire_name()).as_str()),
            ),
            (
                "request",
                Some(canonical::string(request.as_str()).as_str()),
            ),
            ("seq", Some(seq)),
            ("type", Some(canonical::string(MODEL_CALL).as_str())),
        ])
    }

    fn final_output(&self) -> String {
        match self.history.messages().last() {
            Some(Message::Assistant { parts, .. }) => final_output(parts),
            _ => panic!("a completed run ends with the assistant reply"),
        }
    }

    fn outstanding_effects(&self) -> Vec<u64> {
        match &self.phase {
            Phase::AwaitingModel { effect, .. } => vec![*effect],
            Phase::AwaitingTools { slots } => slots
                .iter()
                .filter_map(|slot| slot.effect().map(|(effect, _)| effect))
                .collect(),
            Phase::Closing(closing) => closing.outstanding_effects(),
            Phase::Completed
            | Phase::Halted { .. }
            | Phase::Stopped { .. }
            | Phase::HandedOff { .. } => Vec::new(),
        }
    }

    fn interrupt_journaled_calls(&mut self, journal_len: u64) {
        let Phase::AwaitingTools { slots } = &mut self.phase else {
            return;
        };
        for slot in slots {
            if let SlotProgress::Outstanding { effect, kind } = &mut slot.progress
                && *kind == ToolEffect::ToolCall
                && *effect < journal_len
                && self
                    .agent
                    .tool(&slot.tool)
                    .is_some_and(|tool| tool.at_most_once)
            {
                *kind = ToolEffect::Interrupted;
            }
        }
    }

    fn outstanding_slot(&self, effect: u64, kind: ToolEffect) -> Result<usize, CoreError> {
        let slots = match &self.phase {
            Phase::AwaitingTools { slots } => slots.as_slice(),
            _ => &[],
        };
        slots
            .iter()
            .position(|slot| slot.awaits(effect, kind))
            .ok_or_else(|| not_outstanding(effect, kind.wire_name()))
    }

    fn live_child(&self, effect: u64) -> Result<usize, CoreError> {
        match &self.phase {
            Phase::Closing(closing) => closing
                .position_of(effect)
                .ok_or_else(|| not_outstanding(effect, CHILD_RUN)),
            _ => self.outstanding_slot(effect, ToolEffect::ChildRun),
        }
    }

    fn stop(&mut self, step: &mut StepBuilder, reason: StopReason, tool: Option<String>) {
        let slots = match &mut self.phase {
            Phase::AwaitingTools { slots } => std::mem::take(slots),
            _ => Vec::new(),
        };
        let running_children = slots.into_iter().filter_map(|slot| match slot.effect() {
            Some((effect, ToolEffect::ChildRun)) => Some((effect, slot)),
            _ => None,
        });
        let then = Terminal {
            reason,
            tool,
            step: None,
        };
        self.phase = match Closing::begin(step, &self.tree, then, running_children) {
            Stopping::Stopped(reason) => Phase::Stopped { reason },
            Stopping::Closing(closing) => Phase::Closing(closing),
        };
    }

    fn respond(&mut self, reply: Responded, recorded: Decisions<'_>) -> Step {
        let mut step = self.step(recorded);
        let gen_ai_output = self
            .capture_content
            .then(|| genai::output_messages(&reply.parts));
        let message = Message::assistant(reply.parts, step.next_seq());
        let usage = self
            .managed
            .as_deref_mut()
            .map(|managed| managed.account_reply(reply.usage, message.bytes()));
        let responded = step.entry(Entry::ModelResponded {
            effect: reply.effect,
            content: &reply.content_json,
            gen_ai_output: gen_ai_output.as_ref(),
            stop: reply.stop,
            usage,
        });
        let Message::Assistant { parts, .. } = &message else {
            unreachable!("Message::assistant builds an assistant message");
        };
        let calls: Vec<(&str, &str, &Canonical)> = parts
            .iter()
            .filter_map(|piece| match piece {
                Piece::ToolCall {
                    id,
                    name,
                    arguments,
                } => Some((id.as_str(), name.as_str(), arguments)),
                Piece::Text(_) | Piece::Opaque { .. } => None,
            })
            .collect();
        if reply.stop == Some(Stop::Truncated) {
            self.phase = stopped(&mut step, StopReason::OutputTruncated, None);
        } else if calls.is_empty() {
            step.entry(Entry::RunCompleted {
                output: &final_output(parts),
            });
            self.phase = Phase::Completed;
        } else {
            let verdicts = self.verdicts(&calls);
            if self.hop_limit_hit(&calls, &verdicts) {
                self.phase = stopped(&mut step, StopReason::HandoffLimit, None);
            } else if let Some(tool) = self.tool_cap_hit(&calls, &verdicts) {
                self.phase = stopped(&mut step, StopReason::BudgetToolCalls, Some(&tool));
            } else {
                let slots = calls
                    .iter()
                    .zip(verdicts)
                    .map(|(&call, verdict)| self.slot(&mut step, responded, call, verdict))
                    .collect();
                self.phase = Phase::AwaitingTools { slots };
                self.start_queued_children(&mut step);
            }
        }
        self.history.push(message);
        if matches!(self.phase, Phase::AwaitingTools { .. }) {
            self.call_model_once_tools_resolved(&mut step);
        }
        step.finish(&mut self.next_seq)
    }

    fn verdicts(&self, calls: &[(&str, &str, &Canonical)]) -> Vec<Verdict> {
        let hands_off = calls.iter().any(|&(_, tool, _)| self.agent.hands_off(tool));
        if hands_off && calls.len() > 1 {
            return calls
                .iter()
                .map(|_| Verdict::Reject(HANDOFF_NOT_SOLE_CALL.to_owned()))
                .collect();
        }
        calls
            .iter()
            .map(|&(_, tool, arguments)| self.verdict(tool, arguments))
            .collect()
    }

    fn hop_limit_hit(&self, calls: &[(&str, &str, &Canonical)], verdicts: &[Verdict]) -> bool {
        let hops = self.lineage.as_ref().map_or(0, |lineage| lineage.hops);
        match (calls, verdicts) {
            ([(_, tool, _)], [Verdict::Run { .. }]) => {
                self.agent.hands_off(tool) && hops >= self.agent.spec.caps.max_hops
            }
            _ => false,
        }
    }

    fn verdict(&self, tool: &str, arguments: &Canonical) -> Verdict {
        let Some(spec) = self.agent.tool(tool) else {
            return Verdict::Reject(format!("{UNKNOWN_TOOL_REPLY}: {tool}"));
        };
        let granted = self.agent.spec.permissions.as_deref();
        let check = self.managed.as_deref().map(|managed| managed.check(tool));
        let verdict = tool_verdict(granted, spec, check, &arguments.to_value());
        let starts_a_child = matches!(spec.route, Route::Child { .. });
        let blank_child_input = starts_a_child && tree::child_input(arguments).trim().is_empty();
        if matches!(verdict, Verdict::Run { .. }) && blank_child_input {
            return Verdict::Reject(format!("{INVALID_TOOL_ARGUMENTS}: {BLANK_CHILD_INPUT}"));
        }
        verdict
    }

    fn tool_cap_hit(
        &self,
        calls: &[(&str, &str, &Canonical)],
        verdicts: &[Verdict],
    ) -> Option<String> {
        let managed = self.managed.as_deref()?;
        let dispatching: Vec<&str> = calls
            .iter()
            .zip(verdicts)
            .filter(|(_, verdict)| matches!(verdict, Verdict::Run { .. }))
            .map(|(&(_, tool, _), _)| tool)
            .collect();
        policy::tool_cap_hit(&managed.runtime.budgets, &managed.dispatched, &dispatching)
    }

    fn slot(
        &mut self,
        step: &mut StepBuilder,
        responded: u64,
        (call_id, tool, arguments): (&str, &str, &Canonical),
        verdict: Verdict,
    ) -> Slot {
        let progress = match verdict {
            Verdict::Reject(message) => SlotProgress::rejected(call_id, message, responded),
            Verdict::Deny { rule } => {
                let denied = step.entry(Entry::ToolDenied {
                    call_id,
                    tool,
                    rule,
                });
                SlotProgress::Resolved {
                    message: Message::tool(
                        call_id.to_owned(),
                        ToolOutcome::Error {
                            message: TOOL_CALL_NOT_PERMITTED.to_owned(),
                        },
                        denied,
                    ),
                }
            }
            Verdict::Run { requires_approval } => {
                if let Some(managed) = self.managed.as_deref_mut() {
                    *managed.dispatched.entry(tool.to_owned()).or_default() += 1;
                }
                if self.agent.child_route(tool).is_some() {
                    SlotProgress::Queued { responded }
                } else if requires_approval {
                    SlotProgress::Outstanding {
                        effect: step.effect(Entry::ApprovalRequested { call_id, tool }),
                        kind: ToolEffect::ApprovalRequest,
                    }
                } else {
                    SlotProgress::Outstanding {
                        effect: step.effect(Entry::ToolCalled { call_id, tool }),
                        kind: ToolEffect::ToolCall,
                    }
                }
            }
        };
        Slot {
            call_id: call_id.to_owned(),
            tool: tool.to_owned(),
            arguments: arguments.clone(),
            progress,
        }
    }

    fn start_queued_children(&mut self, step: &mut StepBuilder) {
        let Phase::AwaitingTools { slots } = &mut self.phase else {
            panic!("children are queued only while tool calls are outstanding");
        };
        loop {
            let in_flight = slots.iter().filter(|slot| slot.holds_a_child()).count();
            let queued: Vec<usize> = (0..slots.len())
                .filter(|&index| matches!(slots[index].progress, SlotProgress::Queued { .. }))
                .collect();
            let cap = usize::from(self.agent.spec.caps.max_children);
            let admitted = policy::admit(in_flight, cap, queued.len());
            if admitted == 0 {
                return;
            }
            let managed = self
                .managed
                .as_deref()
                .expect("an as-tool call needs a journal version 2 run, which has agent.runtime");
            let used = managed.used();
            let reserved = self.tree.reserved;
            for &index in &queued[..admitted] {
                let slot = &mut slots[index];
                let SlotProgress::Queued { responded } = slot.progress else {
                    unreachable!("only queued slots are admitted");
                };
                let (agent, mode) = self
                    .agent
                    .child_route(&slot.tool)
                    .expect("only a child route queues a slot");
                let share = tree::share(
                    &managed.runtime.budgets,
                    &used,
                    &reserved,
                    admitted as u64,
                    &self.tree.members[agent].budgets,
                );
                slot.progress = match share {
                    Ok(allotment) => {
                        let effect = step.next_seq();
                        let run_id = tree::child_run_id(&self.run_id, effect);
                        step.effect(Entry::ChildStarted {
                            effect,
                            run_id: &run_id,
                            agent,
                            mode,
                            caller: Caller::Call(&slot.call_id),
                        });
                        self.tree.reserve(Child {
                            effect,
                            run_id,
                            agent: agent.to_owned(),
                            mode,
                            status: ChildStatus::Running,
                            approvals: Vec::new(),
                            held: allotment,
                        });
                        SlotProgress::Outstanding {
                            effect,
                            kind: ToolEffect::ChildRun,
                        }
                    }
                    Err(refusal) => SlotProgress::rejected(
                        &slot.call_id,
                        refusal.wire_name().to_owned(),
                        responded,
                    ),
                };
            }
        }
    }

    fn memory_json(&self, tool: &str, arguments: &Canonical, key: &str) -> Option<Canonical> {
        let Route::Memory { op } = self.agent.tool(tool)?.route else {
            return None;
        };
        let memory = self
            .agent
            .spec
            .memory
            .as_ref()
            .unwrap_or_else(|| panic!("memory tools come from the agent's memory"));
        let namespace = self
            .tree
            .memory_namespace
            .as_deref()
            .unwrap_or(&memory.namespace);
        let ids = match op {
            MemoryOp::Write => Some(canonical::strings(&memory::item_ids(
                &arguments.to_value()["items"],
                key,
            ))),
            MemoryOp::Search => None,
        };
        Some(canonical::sparse_object(&[
            ("ids", ids.as_ref().map(Canonical::as_str)),
            ("name", Some(canonical::string(&memory.name).as_str())),
            ("namespace", Some(canonical::string(namespace).as_str())),
            ("op", Some(canonical::string(op.wire_name()).as_str())),
        ]))
    }

    fn child_run_json(&self, slot: &Slot, effect: u64, key: &Canonical) -> Canonical {
        let child = self.tree.child(effect);
        let lineage = self.lineage.as_ref();
        let depth = lineage.map_or(0, |lineage| lineage.depth);
        let hops = lineage.map_or(0, |lineage| lineage.hops);
        let (depth, hops, input, seed) = match child.mode {
            Mode::Handoff => (
                depth,
                hops + 1,
                self.input.clone(),
                Some(self.handoff_seed()),
            ),
            Mode::Tool | Mode::Step => (depth + 1, hops, tree::child_input(&slot.arguments), None),
        };
        let start = tree::child_start(
            &self.tree.members,
            &ChildStart {
                parent: &self.run_id,
                tenant: self.tenant.as_deref(),
                memory_namespace: self.tree.memory_namespace.as_deref(),
                effect,
                depth,
                hops,
                agent: &child.agent,
                input: &input,
                seed: seed.as_ref(),
                allotment: child.held,
            },
        );
        canonical::object(&[
            ("call_id", canonical::string(&slot.call_id).as_str()),
            ("key", key.as_str()),
            ("mode", canonical::string(child.mode.wire_name()).as_str()),
            ("run_id", canonical::string(&child.run_id).as_str()),
            ("seq", effect.to_string().as_str()),
            ("start", start.as_str()),
            ("type", canonical::string(CHILD_RUN).as_str()),
        ])
    }

    fn handoff_seed(&self) -> Canonical {
        let (_handoff_reply, before) = self
            .history
            .messages()
            .split_last()
            .expect("a handoff follows the reply that calls it");
        let turns: Vec<SeedTurn> = history::handoff_seed(before)
            .iter()
            .map(Message::seed_turn)
            .collect();
        protocol::seed_json(&turns)
    }

    fn awaits_handoff(&self, effect: u64) -> bool {
        let Phase::AwaitingTools { slots } = &self.phase else {
            return false;
        };
        slots
            .iter()
            .any(|slot| slot.awaits(effect, ToolEffect::ChildRun))
            && self.tree.child(effect).mode == Mode::Handoff
    }

    fn hand_off(&mut self, slot: usize, effect: u64, recorded: Decisions<'_>) -> Step {
        let mut step = self.step(recorded);
        step.entry(Entry::ChildCreated { effect });
        let to = self.tree.child(effect).run_id.clone();
        step.entry(Entry::HandedOff {
            call_id: &self.slots_mut()[slot].call_id,
            to: &to,
        });
        self.phase = Phase::HandedOff { to };
        step.finish(&mut self.next_seq)
    }

    fn fail(
        &mut self,
        failed: ModelFailure,
        text: Option<String>,
        recorded: Decisions<'_>,
    ) -> Step {
        let mut step = self.step(recorded);
        step.entry(Entry::ModelFailed {
            effect: failed.effect,
            failure: &failed.failure,
            random: failed.random,
        });
        let managed = self
            .managed
            .as_deref_mut()
            .expect("validate accepts model failures only for a run with agent.runtime");
        if let Some(usage) = failed.failure.usage {
            managed.add_usage(usage);
        }
        if failed.failure.class == Class::ContextOverflow {
            managed.overflows += 1;
        }
        let at = managed.position;
        let next = adopt::after_failure(step.recorded_ahead(), at, &managed.runtime)
            .unwrap_or_else(|| {
                policy::after_failure(
                    &managed.runtime.retry,
                    managed.runtime.chain.len(),
                    at,
                    &failed.failure,
                    failed.random,
                )
            });
        self.phase = match next {
            Next::Retry { delay_ms } => {
                let retry = Position {
                    model: at.model,
                    retries: at.retries + 1,
                };
                next_model_call(
                    Some(managed),
                    &mut self.history,
                    &mut step,
                    retry,
                    Some(delay_ms),
                )
            }
            Next::Fallback { model } => {
                let fallback = Position { model, retries: 0 };
                next_model_call(Some(managed), &mut self.history, &mut step, fallback, None)
            }
            Next::Suspend(reason) => {
                step.entry(Entry::RunSuspended(reason));
                Phase::Halted {
                    reason,
                    failure: FailureReport {
                        status: failed.failure.status,
                        code: failed.failure.code,
                        text,
                    },
                }
            }
        };
        step.finish(&mut self.next_seq)
    }

    fn continue_from_chain_head(&mut self, recorded: Decisions<'_>) -> Step {
        let mut step = self.step(recorded);
        step.entry(Entry::RunContinued);
        self.phase = next_model_call(
            self.managed.as_deref_mut(),
            &mut self.history,
            &mut step,
            CHAIN_HEAD,
            None,
        );
        step.finish(&mut self.next_seq)
    }

    fn close(&mut self, close: Close, recorded: Decisions<'_>) -> Step {
        let mut step = self.step(recorded);
        step.entry(Entry::CloseRequested {
            actor: close.actor.as_deref(),
        });
        self.stop(&mut step, StopReason::Closed, None);
        step.finish(&mut self.next_seq)
    }

    fn record_tool_result(
        &mut self,
        slot: usize,
        result: ToolResult,
        recorded: Decisions<'_>,
    ) -> Step {
        let mut step = self.step(recorded);
        let returned = step.entry(Entry::ToolReturned {
            effect: result.effect,
            outcome: &result.outcome,
        });
        let slot = &mut self.slots_mut()[slot];
        slot.progress = SlotProgress::Resolved {
            message: Message::tool(slot.call_id.clone(), result.outcome, returned),
        };
        self.call_model_once_tools_resolved(&mut step);
        step.finish(&mut self.next_seq)
    }

    fn stop_on_failed_redaction(
        &mut self,
        slot: usize,
        failed: &RedactionFailed,
        recorded: Decisions<'_>,
    ) -> Step {
        let mut step = self.step(recorded);
        let slot = &self.slots_mut()[slot];
        step.entry(Entry::RedactionFailed {
            effect: failed.effect,
            call_id: &slot.call_id,
            pointer: &failed.pointer,
        });
        let tool = slot.tool.clone();
        self.stop(&mut step, StopReason::RedactionFailed, Some(tool));
        step.finish(&mut self.next_seq)
    }

    fn record_approval(
        &mut self,
        slot: usize,
        approval: Approval,
        recorded: Decisions<'_>,
    ) -> Step {
        let mut step = self.step(recorded);
        let decided = step.entry(Entry::ApprovalDecided {
            effect: approval.effect,
            approved: approval.approved,
            reason: approval.reason.as_deref(),
            actor: approval.actor.as_deref(),
        });
        let slot = &mut self.slots_mut()[slot];
        slot.progress = if approval.approved {
            SlotProgress::Outstanding {
                effect: step.effect(Entry::ToolCalled {
                    call_id: &slot.call_id,
                    tool: &slot.tool,
                }),
                kind: ToolEffect::ToolCall,
            }
        } else {
            SlotProgress::Resolved {
                message: Message::tool(
                    slot.call_id.clone(),
                    ToolOutcome::Error {
                        message: denial_message(approval.reason.as_deref()),
                    },
                    decided,
                ),
            }
        };
        self.call_model_once_tools_resolved(&mut step);
        step.finish(&mut self.next_seq)
    }

    fn record_child_result(
        &mut self,
        child: usize,
        result: ChildResult,
        recorded: Decisions<'_>,
    ) -> Step {
        let mut step = self.step(recorded);
        let effect = result.effect;
        let status = result.outcome.status();
        let outcome = match result.outcome {
            ChildOutcome::Suspended { approvals } => {
                step.entry(Entry::ChildSuspended {
                    effect,
                    approvals: &approvals,
                });
                self.tree.suspend(effect, approvals);
                if let Phase::AwaitingTools { slots } = &mut self.phase {
                    slots[child].progress = SlotProgress::ChildSuspended { effect };
                }
                return step.finish(&mut self.next_seq);
            }
            ChildOutcome::Completed { ref output, .. } => {
                ToolOutcome::Output(canonical::string(output))
            }
            ChildOutcome::Stopped { ref code, .. } | ChildOutcome::Refused { ref code } => {
                ToolOutcome::Error {
                    message: code.clone(),
                }
            }
        };
        let returned = step.entry(Entry::ChildReturned {
            effect,
            outcome: &result.outcome,
        });
        self.tree.release(effect, status);
        if let Some(spent) = result.outcome.spent() {
            self.managed
                .as_deref_mut()
                .expect("a run with children has agent.runtime")
                .add_child_spent(spent);
        }
        match &mut self.phase {
            Phase::Closing(closing) => {
                if let Some(reason) = closing.settle(effect, &mut step) {
                    self.phase = Phase::Stopped { reason };
                }
            }
            _ => {
                let slot = &mut self.slots_mut()[child];
                slot.progress = SlotProgress::Resolved {
                    message: Message::tool(slot.call_id.clone(), outcome, returned),
                };
                self.start_queued_children(&mut step);
                self.call_model_once_tools_resolved(&mut step);
            }
        }
        step.finish(&mut self.next_seq)
    }

    fn call_model_once_tools_resolved(&mut self, step: &mut StepBuilder) {
        let slots = self.slots_mut();
        if !slots.iter().all(Slot::is_resolved) {
            return;
        }
        for slot in std::mem::take(slots) {
            self.history.push(slot.into_message());
        }
        let next_turn = Position {
            model: self
                .managed
                .as_ref()
                .map_or(0, |managed| managed.position.model),
            retries: 0,
        };
        self.phase = next_model_call(
            self.managed.as_deref_mut(),
            &mut self.history,
            step,
            next_turn,
            None,
        );
    }

    fn slots_mut(&mut self) -> &mut Vec<Slot> {
        match &mut self.phase {
            Phase::AwaitingTools { slots } => slots,
            _ => panic!("tool slots exist only while tool calls are outstanding"),
        }
    }
}

fn next_model_call(
    managed: Option<&mut Managed>,
    history: &mut History,
    step: &mut StepBuilder,
    at: Position,
    delay_ms: Option<u64>,
) -> Phase {
    let Some(managed) = managed else {
        return Phase::AwaitingModel {
            effect: step.effect(Entry::ModelCalled(None)),
            stream: None,
        };
    };
    if let Some(reason) = policy::budget_stop(&managed.runtime.budgets, &managed.used()) {
        return stopped(step, reason, None);
    }
    let fit = match adopt::gate(step.recorded(), history) {
        Some(Gate::TooLarge) => Fit::TooLarge,
        Some(Gate::Trim(groups)) => Fit::Trimmed(history.trim_oldest_groups(groups)),
        Some(Gate::Fits) => Fit::Fits,
        None => managed.fit(history, at.model),
    };
    match fit {
        Fit::Fits => {}
        Fit::Trimmed(dropped) => {
            step.entry(Entry::HistoryTrimmed(dropped));
        }
        Fit::TooLarge => return stopped(step, StopReason::ContextTooLarge, None),
    }
    managed.model_calls += 1;
    managed.position = at;
    managed.delay_ms = delay_ms;
    managed.request_bytes = managed.fixed_bytes + history.bytes();
    let entry = &managed.runtime.chain[at.model];
    Phase::AwaitingModel {
        effect: step.effect(Entry::ModelCalled(Some(ModelCall {
            attempt: at.retries,
            delay_ms,
            model: &entry.model,
            provider: entry.provider,
        }))),
        stream: None,
    }
}

fn stopped(step: &mut StepBuilder, reason: StopReason, tool: Option<&str>) -> Phase {
    let then = Terminal {
        reason,
        tool: tool.map(str::to_owned),
        step: None,
    };
    Phase::Stopped {
        reason: then.journal(step),
    }
}

impl Managed {
    fn new(runtime: Runtime, agent: &AgentConfig) -> Managed {
        let checks = agent
            .spec
            .tools
            .iter()
            .map(|tool| (tool.name.clone(), ToolCheck::of(tool)))
            .collect();
        let fixed_bytes =
            (agent.instructions.as_str().len() + agent.offered_tools.as_str().len()) as u64;
        Managed {
            ratios: vec![Ratio::START; runtime.chain.len()],
            runtime,
            checks,
            fixed_bytes,
            position: CHAIN_HEAD,
            delay_ms: None,
            request_bytes: 0,
            overflows: 0,
            steps: 0,
            model_calls: 0,
            input_tokens: 0,
            output_tokens: 0,
            dispatched: BTreeMap::new(),
            spent_by_children: NOTHING_USED,
        }
    }

    fn entry(&self) -> &ChainEntry {
        &self.runtime.chain[self.position.model]
    }

    fn decode(&self, http: &ModelHttp) -> Decoded {
        codec::decode(
            self.entry(),
            http.status,
            &http.headers,
            &http.body,
            http.now_ms,
        )
    }

    fn accept(&self, effect: u64, random: u32, decoded: Decoded, secrets: &Secrets) -> Accepted {
        match decoded {
            Decoded::Reply(reply) if !history::is_recordable(&reply.parts) => Accepted::Failed {
                failed: ModelFailure {
                    effect,
                    failure: Failure {
                        class: Class::InvalidResponse,
                        status: None,
                        code: None,
                        retry_after_ms: None,
                        usage: reply.usage,
                    },
                    random,
                },
                text: None,
            },
            Decoded::Reply(reply) => {
                let parts = redact::redact_parts(secrets, reply.parts);
                Accepted::Responded(Responded {
                    effect,
                    content_json: history::content_json(&parts),
                    parts,
                    stop: Some(reply.stop),
                    usage: reply.usage,
                })
            }
            Decoded::Failure { failure, text } => Accepted::Failed {
                failed: ModelFailure {
                    effect,
                    failure: Failure {
                        code: failure
                            .code
                            .map(|code| redact::redact_string(secrets, code)),
                        ..failure
                    },
                    random,
                },
                text: text
                    .map(|raw| redact::redact_string(secrets, raw))
                    .as_deref()
                    .and_then(sanitize_text),
            },
        }
    }

    fn ratio(&self, model: usize) -> Ratio {
        self.ratios[model].inflated(self.overflows)
    }

    fn used(&self) -> Used {
        let own_tokens = self.input_tokens.saturating_add(self.output_tokens);
        Used {
            steps: self.steps.saturating_add(self.spent_by_children.steps),
            model_calls: self
                .model_calls
                .saturating_add(self.spent_by_children.model_calls),
            tokens: own_tokens.saturating_add(self.spent_by_children.tokens),
        }
    }

    fn add_child_spent(&mut self, spent: &Spent) {
        self.spent_by_children = self.spent_by_children.plus(spent);
    }

    fn spent_json(&self) -> Canonical {
        let used = self.used();
        canonical::encode(&json!({
            "model_calls": used.model_calls,
            "steps": used.steps,
            "tokens": used.tokens,
            "tools": self.dispatched,
        }))
    }

    fn add_usage(&mut self, usage: Usage) {
        self.input_tokens = self.input_tokens.saturating_add(usage.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(usage.output_tokens);
    }

    fn account_reply(&mut self, reported: Option<Usage>, reply_bytes: u64) -> Usage {
        let model = self.position.model;
        let usage = reported.unwrap_or_else(|| {
            let ratio = self.ratio(model);
            Usage {
                input_tokens: policy::estimate(self.request_bytes, ratio),
                output_tokens: policy::estimate(reply_bytes, ratio),
                estimated: true,
            }
        });
        if !usage.estimated
            && let Some(ratio) = Ratio::calibrated(usage.input_tokens, self.request_bytes)
        {
            self.ratios[model] = ratio;
        }
        self.steps += 1;
        self.add_usage(usage);
        usage
    }

    fn fit(&self, history: &mut History, model: usize) -> Fit {
        let entry = &self.runtime.chain[model];
        let limit = policy::limit(
            entry.context_window,
            entry.max_output_tokens,
            self.runtime.trim_margin_pct,
        );
        let ratio = self.ratio(model);
        let total = self.fixed_bytes + history.bytes();
        if policy::estimate(total, ratio) <= limit {
            return Fit::Fits;
        }
        let shape = history.trim_shape();
        let fixed = shape.kept + Footprint::plain(self.fixed_bytes);
        match policy::trim(limit, fixed, &shape.droppable, ratio) {
            Trim::Keep => Fit::Fits,
            Trim::Drop(count) => Fit::Trimmed(history.trim_oldest_groups(count)),
            Trim::TooLarge => Fit::TooLarge,
        }
    }

    fn check(&self, tool: &str) -> &ToolCheck {
        self.checks
            .get(tool)
            .unwrap_or_else(|| panic!("every agent tool has a checked schema: {tool}"))
    }

    fn mcp_json(&self, tool: &str, arguments: &Canonical) -> Option<Canonical> {
        self.check(tool).mcp_json(arguments)
    }
}

impl SlotProgress {
    fn rejected(call_id: &str, message: String, responded: u64) -> SlotProgress {
        SlotProgress::Resolved {
            message: Message::tool(
                call_id.to_owned(),
                ToolOutcome::Error { message },
                responded,
            ),
        }
    }
}

impl Slot {
    fn effect(&self) -> Option<(u64, ToolEffect)> {
        match self.progress {
            SlotProgress::Outstanding { effect, kind } => Some((effect, kind)),
            SlotProgress::ChildSuspended { effect } => Some((effect, ToolEffect::ChildRun)),
            SlotProgress::Queued { .. } | SlotProgress::Resolved { .. } => None,
        }
    }

    fn awaits(&self, effect: u64, kind: ToolEffect) -> bool {
        self.effect() == Some((effect, kind))
    }

    fn runs(&self) -> bool {
        matches!(
            self.progress,
            SlotProgress::Outstanding {
                kind: ToolEffect::ToolCall | ToolEffect::Interrupted | ToolEffect::ChildRun,
                ..
            }
        )
    }

    fn holds_a_child(&self) -> bool {
        matches!(self.effect(), Some((_, ToolEffect::ChildRun)))
    }

    fn is_resolved(&self) -> bool {
        matches!(self.progress, SlotProgress::Resolved { .. })
    }

    fn into_message(self) -> Message {
        match self.progress {
            SlotProgress::Resolved { message } => message,
            SlotProgress::Outstanding { .. }
            | SlotProgress::Queued { .. }
            | SlotProgress::ChildSuspended { .. } => {
                panic!("an unresolved tool call has no message")
            }
        }
    }
}

pub(crate) fn interrupted_result(effect: u64) -> ToolResult {
    ToolResult {
        effect,
        outcome: ToolOutcome::Error {
            message: TOOL_INTERRUPTED.to_owned(),
        },
    }
}

fn denial_message(reason: Option<&str>) -> String {
    match reason {
        Some(reason) => format!("{TOOL_CALL_DENIED}: {reason}"),
        None => TOOL_CALL_DENIED.to_owned(),
    }
}

fn final_output(parts: &[Piece]) -> String {
    parts
        .iter()
        .filter_map(|piece| match piece {
            Piece::Text(text) => Some(text.as_str()),
            Piece::ToolCall { .. } | Piece::Opaque { .. } => None,
        })
        .collect()
}

impl AgentConfig {
    fn of(agent: Agent) -> AgentConfig {
        let granted = agent.permissions.as_deref();
        let offered: Vec<usize> = (0..agent.tools.len())
            .filter(|&index| permissions::offered(granted, &agent.tools[index]))
            .collect();
        let offered_tools: Vec<Canonical> = offered
            .iter()
            .map(|&index| {
                let tool = &agent.tools[index];
                canonical::object(&[
                    ("description", canonical::string(&tool.description).as_str()),
                    ("name", canonical::string(&tool.name).as_str()),
                    ("parameters", tool.parameters.as_str()),
                ])
            })
            .collect();
        AgentConfig {
            instructions: canonical::string(&agent.instructions),
            model: canonical::string(&agent.model),
            offered,
            offered_tools: canonical::array_of(&offered_tools),
            index_by_tool: (0..)
                .zip(&agent.tools)
                .map(|(index, tool)| (tool.name.clone(), index))
                .collect(),
            spec: agent,
        }
    }

    fn tool(&self, name: &str) -> Option<&ToolSpec> {
        self.index_by_tool
            .get(name)
            .map(|&index| &self.spec.tools[index])
    }

    fn child_route(&self, tool: &str) -> Option<(&str, Mode)> {
        match &self.tool(tool)?.route {
            Route::Child { agent, mode } => Some((agent.as_str(), *mode)),
            Route::Host | Route::Mcp(_) | Route::Memory { .. } => None,
        }
    }

    fn hands_off(&self, tool: &str) -> bool {
        matches!(self.child_route(tool), Some((_, Mode::Handoff)))
    }

    fn offered_specs(&self) -> Vec<&ToolSpec> {
        self.offered
            .iter()
            .map(|&index| &self.spec.tools[index])
            .collect()
    }
}
