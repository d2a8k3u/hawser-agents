use std::borrow::Cow;

use crate::canonical::{self, Canonical};
use crate::codec::{Class, Failure, Provider, Stop, Usage};
use crate::history::Dropped;
use crate::permissions::RuleId;
use crate::policy::{Reason, StopReason};
use crate::protocol::{
    self, ChildOutcome, CoreError, ErrorKind, Fields, Input, Mode, ModelFailure, Path,
    PendingApproval, SeedTurn, ToolOutcome, invalid_input,
};
use crate::tree::Lineage;
use serde_json::Value;

const ENVELOPE: &[&str] = &["seq", "type", "v"];
const NO_MESSAGES_DROPPED: u64 = 0;
const DEFAULT_CASE: &str = "default";
const CALL_ID: &str = "call_id";
const STEP: &str = "step";
const REASON: &str = "reason";

pub enum Recorded {
    Input(Box<Input>),
    Decision(Decision),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    ModelCalled {
        attempt: Option<u64>,
        delay_ms: Option<u64>,
        model: Option<String>,
    },
    HistoryTrimmed {
        dropped: u64,
        from_seq: Option<u64>,
        to_seq: Option<u64>,
    },
    Suspended(Reason),
    Stopped(StopReason),
    Other,
}

#[derive(Clone, Copy)]
pub struct Decisions<'j> {
    first_seq: u64,
    entries: &'j [Decision],
}

impl<'j> Decisions<'j> {
    pub const NONE: Decisions<'static> = Decisions {
        first_seq: 0,
        entries: &[],
    };

    pub fn starting_at(first_seq: u64, entries: &'j [Decision]) -> Decisions<'j> {
        Decisions { first_seq, entries }
    }

    pub fn at(&self, seq: u64) -> Option<&'j Decision> {
        self.from(seq).first()
    }

    pub fn from(&self, seq: u64) -> &'j [Decision] {
        seq.checked_sub(self.first_seq)
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|offset| self.entries.get(offset..))
            .unwrap_or(&[])
    }
}

impl Recorded {
    pub fn is_run_started(&self) -> bool {
        matches!(self, Recorded::Input(input) if matches!(**input, Input::Start(_)))
    }
}

pub struct Versioned {
    pub version: u64,
    pub recorded: Recorded,
}

pub fn parse_entry(text: &str, seq: u64) -> Result<Versioned, CoreError> {
    parse_recorded(text).map_err(|error| invalid_journal(seq, &error.message))
}

pub fn invalid_journal(seq: u64, problem: &str) -> CoreError {
    entry_error(ErrorKind::InvalidJournal, seq, problem)
}

pub fn non_determinism(seq: u64, problem: &str) -> CoreError {
    entry_error(ErrorKind::NonDeterminism, seq, problem)
}

fn entry_error(kind: ErrorKind, seq: u64, problem: &str) -> CoreError {
    CoreError {
        kind,
        message: format!("journal[{seq}]: {problem}"),
        seq: Some(seq),
    }
}

#[derive(Clone, Copy)]
enum Member {
    Text,
    Count,
    Indices,
    Case,
}

impl Member {
    fn check(self, fields: &Fields, key: &'static str) -> Result<(), CoreError> {
        match self {
            Member::Text => fields.string(key).map(drop),
            Member::Count => fields.u64(key).map(drop),
            Member::Indices => {
                if fields.array(key)?.iter().all(Value::is_u64) {
                    return Ok(());
                }
                Err(invalid_input(
                    &fields.path.key(key),
                    "must be an array of non-negative integers",
                ))
            }
            Member::Case => {
                let case = fields.required(key)?;
                if case.is_u64() || case == DEFAULT_CASE {
                    return Ok(());
                }
                Err(invalid_input(
                    &fields.path.key(key),
                    "must be a case index or default",
                ))
            }
        }
    }
}

fn parse_recorded(text: &str) -> Result<Versioned, CoreError> {
    let document = protocol::parse_document(text.as_bytes())?;
    let root = Path::Root;
    let fields = Fields::enveloped(&document, &root, ENVELOPE)?;
    fields.u64("seq")?;
    fields.u64("v")?;
    Ok(Versioned {
        version: protocol::parse_version(&fields)?,
        recorded: parse_payload(&fields)?,
    })
}

fn parse_payload(fields: &Fields) -> Result<Recorded, CoreError> {
    use Member::{Case, Count, Indices, Text};
    let input = |input: Input| Recorded::Input(Box::new(input));
    match fields.string("type")? {
        "run_started" => protocol::parse_start(fields)
            .map(|start| Input::Start(Box::new(start)))
            .map(input),
        "model_responded" => protocol::parse_model_result(fields).map(input),
        "model_failed" => parse_model_failed(fields)
            .map(Input::ModelFailure)
            .map(input),
        "tool_returned" => protocol::parse_tool_result(fields)
            .map(Input::ToolResult)
            .map(input),
        "approval_decided" => protocol::parse_approval(fields)
            .map(Input::Approval)
            .map(input),
        "run_continued" => fields.reject_unknown(&[]).map(|()| input(Input::Continue)),
        "close_requested" => protocol::parse_close(fields).map(Input::Close).map(input),
        "redaction_failed" => protocol::parse_redaction_failed(fields)
            .map(Input::RedactionFailed)
            .map(input),
        "model_called" => check_members(
            fields,
            &[],
            &[("attempt", Count), ("delay_ms", Count), ("model", Text)],
        )
        .and_then(|()| model_called(fields)),
        "tool_called" | "approval_requested" => {
            decision_entry(fields, &[("call_id", Text), ("tool", Text)], &[])
        }
        "tool_denied" => decision_entry(
            fields,
            &[("call_id", Text), ("tool", Text)],
            &[("rule", Text)],
        ),
        "run_completed" => decision_entry(fields, &[("output", Text)], &[]),
        "history_trimmed" => check_members(
            fields,
            &[("dropped", Count)],
            &[("from_seq", Count), ("to_seq", Count)],
        )
        .and_then(|()| history_trimmed(fields)),
        "run_suspended" => check_members(fields, &[(REASON, Text)], &[]).and_then(|()| {
            decision_for_reason(fields, Reason::from_wire_name, Decision::Suspended)
        }),
        "run_stopped" => check_members(fields, &[(REASON, Text)], &[(STEP, Text), ("tool", Text)])
            .and_then(|()| {
                decision_for_reason(fields, StopReason::from_wire_name, Decision::Stopped)
            }),
        "step_started" => decision_entry(
            fields,
            &[("effect", Count), (STEP, Text)],
            &[("item", Indices)],
        ),
        "branch_taken" => decision_entry(fields, &[("case", Case), (STEP, Text)], &[]),
        "child_returned" => protocol::parse_child_returned(fields)
            .map(Input::ChildResult)
            .map(input),
        "child_suspended" => protocol::parse_child_suspended(fields)
            .map(Input::ChildResult)
            .map(input),
        "child_created" => protocol::parse_child_created(fields)
            .map(Input::ChildCreated)
            .map(input),
        "handed_off" => decision_entry(fields, &[("call_id", Text), ("to", Text)], &[]),
        "close_child" => decision_entry(fields, &[("effect", Count), ("run_id", Text)], &[]),
        "child_started" => {
            let started_by_one_caller =
                fields.optional(CALL_ID).is_some() != fields.optional(STEP).is_some();
            if !started_by_one_caller {
                return Err(invalid_input(
                    fields.path,
                    "exactly one of call_id, step is required",
                ));
            }
            decision_entry(
                fields,
                &[
                    ("agent", Text),
                    ("effect", Count),
                    ("mode", Text),
                    ("run_id", Text),
                ],
                &[(CALL_ID, Text), (STEP, Text)],
            )
        }
        _ => Err(protocol::invalid_input(
            &fields.path.key("type"),
            "unknown entry type",
        )),
    }
}

fn decision_entry(
    fields: &Fields,
    required: &[(&'static str, Member)],
    optional: &[(&'static str, Member)],
) -> Result<Recorded, CoreError> {
    check_members(fields, required, optional).map(|()| Recorded::Decision(Decision::Other))
}

fn model_called(fields: &Fields) -> Result<Recorded, CoreError> {
    Ok(Recorded::Decision(Decision::ModelCalled {
        attempt: fields.optional_u64("attempt")?,
        delay_ms: fields.optional_u64("delay_ms")?,
        model: fields.optional_string("model")?.map(str::to_owned),
    }))
}

fn history_trimmed(fields: &Fields) -> Result<Recorded, CoreError> {
    Ok(Recorded::Decision(Decision::HistoryTrimmed {
        dropped: fields.u64("dropped")?,
        from_seq: fields.optional_u64("from_seq")?,
        to_seq: fields.optional_u64("to_seq")?,
    }))
}

fn decision_for_reason<R>(
    fields: &Fields,
    from_wire_name: fn(&str) -> Option<R>,
    decision: fn(R) -> Decision,
) -> Result<Recorded, CoreError> {
    let reason = from_wire_name(fields.string(REASON)?);
    Ok(Recorded::Decision(reason.map_or(Decision::Other, decision)))
}

fn check_members(
    fields: &Fields,
    required: &[(&'static str, Member)],
    optional: &[(&'static str, Member)],
) -> Result<(), CoreError> {
    let allowed: Vec<&str> = required
        .iter()
        .chain(optional)
        .map(|&(key, _)| key)
        .collect();
    fields.reject_unknown(&allowed)?;
    for &(key, member) in required {
        member.check(fields, key)?;
    }
    for &(key, member) in optional {
        if fields.optional(key).is_some() {
            member.check(fields, key)?;
        }
    }
    Ok(())
}

fn parse_model_failed(fields: &Fields) -> Result<ModelFailure, CoreError> {
    fields.reject_unknown(&[
        "class",
        "code",
        "effect",
        "random",
        "retry_after_ms",
        "status",
        "usage",
    ])?;
    let class = Class::from_wire_name(fields.string("class")?)
        .ok_or_else(|| invalid_input(&fields.path.key("class"), "unknown failure class"))?;
    let status = fields
        .optional_u64("status")?
        .map(|status| {
            u16::try_from(status).map_err(|_| {
                invalid_input(&fields.path.key("status"), "must be an HTTP status code")
            })
        })
        .transpose()?;
    let usage_path = fields.path.key("usage");
    Ok(ModelFailure {
        effect: fields.u64("effect")?,
        failure: Failure {
            class,
            status,
            code: fields.optional_string("code")?.map(str::to_owned),
            retry_after_ms: fields.optional_u64("retry_after_ms")?,
            usage: fields
                .optional("usage")
                .map(|usage| protocol::parse_usage(usage, &usage_path))
                .transpose()?,
        },
        random: protocol::parse_random(fields)?,
    })
}

pub struct ModelCall<'a> {
    pub attempt: u64,
    pub delay_ms: Option<u64>,
    pub model: &'a str,
    pub provider: Provider,
}

#[derive(Clone, Copy)]
pub enum Caller<'a> {
    Call(&'a str),
    Step(&'a str),
}

pub enum Entry<'a> {
    WorkflowStarted {
        workflow: &'a Canonical,
        agents: Option<&'a Canonical>,
        tools: &'a Canonical,
        mcp_servers: &'a [String],
        memory_namespace: Option<&'a str>,
        input: &'a Canonical,
        run_id: &'a str,
        tenant: Option<&'a str>,
    },
    RunStarted {
        agent: &'a Canonical,
        agents: Option<&'a Canonical>,
        lineage: Option<&'a Lineage>,
        memory_namespace: Option<&'a str>,
        input: &'a str,
        seed: Option<&'a [SeedTurn]>,
        run_id: &'a str,
        tenant: Option<&'a str>,
    },
    ModelResponded {
        effect: u64,
        content: &'a Canonical,
        gen_ai_output: Option<&'a Canonical>,
        stop: Option<Stop>,
        usage: Option<Usage>,
    },
    ModelFailed {
        effect: u64,
        failure: &'a Failure,
        random: u32,
    },
    ToolReturned {
        effect: u64,
        outcome: &'a ToolOutcome,
    },
    ApprovalDecided {
        effect: u64,
        approved: bool,
        reason: Option<&'a str>,
        actor: Option<&'a str>,
    },
    RunContinued,
    CloseRequested {
        actor: Option<&'a str>,
    },
    RedactionFailed {
        effect: u64,
        call_id: &'a str,
        pointer: &'a str,
    },
    ModelCalled(Option<ModelCall<'a>>),
    ToolCalled {
        call_id: &'a str,
        tool: &'a str,
    },
    ApprovalRequested {
        call_id: &'a str,
        tool: &'a str,
    },
    ToolDenied {
        call_id: &'a str,
        tool: &'a str,
        rule: Option<RuleId>,
    },
    RunCompleted {
        output: &'a str,
    },
    HistoryTrimmed(Option<Dropped>),
    RunSuspended(Reason),
    RunStopped {
        reason: StopReason,
        tool: Option<&'a str>,
        step: Option<&'a str>,
    },
    StepStarted {
        effect: u64,
        step: &'a str,
        item: &'a [usize],
    },
    BranchTaken {
        step: &'a str,
        case: Option<usize>,
    },
    ChildStarted {
        effect: u64,
        run_id: &'a str,
        agent: &'a str,
        mode: Mode,
        caller: Caller<'a>,
    },
    ChildReturned {
        effect: u64,
        outcome: &'a ChildOutcome,
    },
    ChildSuspended {
        effect: u64,
        approvals: &'a [PendingApproval],
    },
    CloseChild {
        effect: u64,
        run_id: &'a str,
    },
    ChildCreated {
        effect: u64,
    },
    HandedOff {
        call_id: &'a str,
        to: &'a str,
    },
}

type Members<'a> = Vec<(&'static str, Cow<'a, str>)>;

impl<'a> Entry<'a> {
    pub fn encode(&self, seq: u64, version: u64) -> Canonical {
        let mut members = self.payload();
        members.push(("v", count(version)));
        self.with_envelope(members, seq)
    }

    pub fn event(&self, seq: u64, capture_content: bool) -> Canonical {
        let mut members = self.event_members();
        if capture_content {
            members.extend(self.content_members());
        }
        self.with_envelope(members, seq)
    }

    fn content_members(&self) -> Members<'a> {
        match *self {
            Entry::ModelResponded {
                content,
                gen_ai_output,
                ..
            } => {
                let mut members = vec![("content", Cow::Borrowed(content.as_str()))];
                members.extend(
                    gen_ai_output.map(|output| ("gen_ai_output", Cow::Borrowed(output.as_str()))),
                );
                members
            }
            Entry::ToolReturned {
                outcome: ToolOutcome::Output(output),
                ..
            } => vec![("output", Cow::Borrowed(output.as_str()))],
            Entry::ChildReturned {
                outcome: ChildOutcome::Completed { output, .. },
                ..
            } => vec![("output", text(output))],
            _ => Vec::new(),
        }
    }

    fn with_envelope(&self, mut members: Members, seq: u64) -> Canonical {
        members.push(("seq", Cow::Owned(seq.to_string())));
        members.push((
            "type",
            Cow::Owned(canonical::string(self.type_name()).into()),
        ));
        members.sort_unstable_by_key(|&(key, _)| key);
        let members: Vec<(&'static str, &str)> = members
            .iter()
            .map(|(key, value)| (*key, value.as_ref()))
            .collect();
        canonical::object(&members)
    }

    fn payload(&self) -> Members<'a> {
        match *self {
            Entry::WorkflowStarted {
                workflow,
                agents,
                tools,
                mcp_servers,
                memory_namespace,
                input,
                run_id,
                tenant,
            } => {
                let mut members = vec![
                    ("input", Cow::Borrowed(input.as_str())),
                    ("run_id", text(run_id)),
                    ("tools", Cow::Borrowed(tools.as_str())),
                    ("workflow", Cow::Borrowed(workflow.as_str())),
                ];
                if let Some(agents) = agents {
                    members.push(("agents", Cow::Borrowed(agents.as_str())));
                }
                if !mcp_servers.is_empty() {
                    members.push((
                        "mcp_servers",
                        Cow::Owned(canonical::strings(mcp_servers).into()),
                    ));
                }
                if let Some(memory_namespace) = memory_namespace {
                    members.push(("memory_namespace", text(memory_namespace)));
                }
                if let Some(tenant) = tenant {
                    members.push(("tenant", text(tenant)));
                }
                members
            }
            Entry::RunStarted {
                agent,
                agents,
                lineage,
                memory_namespace,
                input,
                seed,
                run_id,
                tenant,
            } => {
                let mut members = vec![
                    ("agent", Cow::Borrowed(agent.as_str())),
                    ("input", text(input)),
                    ("run_id", text(run_id)),
                ];
                if let Some(agents) = agents {
                    members.push(("agents", Cow::Borrowed(agents.as_str())));
                }
                if let Some(lineage) = lineage {
                    members.push((
                        "lineage",
                        Cow::Owned(canonical::encode(&lineage.to_value()).into()),
                    ));
                }
                if let Some(memory_namespace) = memory_namespace {
                    members.push(("memory_namespace", text(memory_namespace)));
                }
                if let Some(seed) = seed {
                    members.push(("seed", Cow::Owned(protocol::seed_json(seed).into())));
                }
                if let Some(tenant) = tenant {
                    members.push(("tenant", text(tenant)));
                }
                members
            }
            Entry::ModelResponded {
                effect,
                content,
                stop,
                usage,
                ..
            } => {
                let stop = stop.map(|stop| canonical::string(stop.wire_name()));
                let usage = usage.as_ref().map(usage_json);
                let response = canonical::sparse_object(&[
                    ("content", Some(content.as_str())),
                    ("stop", stop.as_ref().map(Canonical::as_str)),
                    ("usage", usage.as_ref().map(Canonical::as_str)),
                ]);
                vec![
                    ("effect", count(effect)),
                    ("response", Cow::Owned(response.into())),
                ]
            }
            Entry::ModelFailed {
                effect,
                failure,
                random,
            } => {
                let mut members = failure_members(effect, failure);
                members.push(("random", count(u64::from(random))));
                if let Some(retry_after_ms) = failure.retry_after_ms {
                    members.push(("retry_after_ms", count(retry_after_ms)));
                }
                members
            }
            Entry::ToolReturned {
                effect,
                outcome: ToolOutcome::Output(output),
            } => vec![
                ("effect", count(effect)),
                ("output", Cow::Borrowed(output.as_str())),
            ],
            Entry::ToolReturned {
                effect,
                outcome: ToolOutcome::Error { message },
            } => vec![
                ("effect", count(effect)),
                ("error", Cow::Owned(tool_error(message).into())),
            ],
            Entry::ApprovalDecided {
                effect,
                approved,
                reason,
                actor,
            } => {
                let mut members = vec![
                    ("approved", Cow::Owned(approved.to_string())),
                    ("effect", count(effect)),
                ];
                if let Some(reason) = reason {
                    members.push(("reason", text(reason)));
                }
                members.extend(actor_members(actor));
                members
            }
            Entry::CloseRequested { actor } => actor_members(actor),
            Entry::RedactionFailed {
                effect,
                call_id,
                pointer,
            } => vec![
                ("call_id", text(call_id)),
                ("effect", count(effect)),
                ("pointer", text(pointer)),
            ],
            Entry::ModelCalled(Some(ref call)) => {
                let mut members = vec![
                    ("attempt", count(call.attempt)),
                    ("model", text(call.model)),
                ];
                if let Some(delay_ms) = call.delay_ms {
                    members.push(("delay_ms", count(delay_ms)));
                }
                members
            }
            Entry::RunContinued | Entry::ModelCalled(None) => Vec::new(),
            Entry::ToolCalled { call_id, tool } | Entry::ApprovalRequested { call_id, tool } => {
                vec![("call_id", text(call_id)), ("tool", text(tool))]
            }
            Entry::ToolDenied {
                call_id,
                tool,
                rule,
            } => {
                let mut members = vec![("call_id", text(call_id)), ("tool", text(tool))];
                if let Some(rule) = rule {
                    members.push(("rule", text(&rule.to_string())));
                }
                members
            }
            Entry::RunCompleted { output } => vec![("output", text(output))],
            Entry::HistoryTrimmed(None) => vec![("dropped", count(NO_MESSAGES_DROPPED))],
            Entry::HistoryTrimmed(Some(dropped)) => vec![
                ("dropped", count(dropped.messages)),
                ("from_seq", count(dropped.from_seq)),
                ("to_seq", count(dropped.to_seq)),
            ],
            Entry::RunSuspended(reason) => vec![("reason", text(reason.wire_name()))],
            Entry::RunStopped { reason, tool, step } => stop_members(reason, tool, step),
            Entry::StepStarted { effect, step, item } => {
                let mut members = vec![("effect", count(effect)), (STEP, text(step))];
                if !item.is_empty() {
                    let indices: Vec<String> = item.iter().map(usize::to_string).collect();
                    let indices: Vec<&str> = indices.iter().map(String::as_str).collect();
                    members.push(("item", Cow::Owned(canonical::array(&indices).into())));
                }
                members
            }
            Entry::BranchTaken { step, case } => vec![
                (
                    "case",
                    match case {
                        Some(index) => Cow::Owned(index.to_string()),
                        None => text(DEFAULT_CASE),
                    },
                ),
                (STEP, text(step)),
            ],
            Entry::ChildStarted {
                effect,
                run_id,
                agent,
                mode,
                caller,
            } => vec![
                ("agent", text(agent)),
                match caller {
                    Caller::Call(call_id) => (CALL_ID, text(call_id)),
                    Caller::Step(step) => (STEP, text(step)),
                },
                ("effect", count(effect)),
                ("mode", text(mode.wire_name())),
                ("run_id", text(run_id)),
            ],
            Entry::ChildReturned { effect, outcome } => {
                let mut members = returned_members(effect, outcome);
                members.extend(self.content_members());
                if let Some(spent) = outcome.spent() {
                    members.push(("spent", Cow::Owned(spent.to_json().into())));
                }
                let handed_off_to = outcome.handed_off_to();
                if !handed_off_to.is_empty() {
                    members.push((
                        "handed_off_to",
                        Cow::Owned(canonical::strings(handed_off_to).into()),
                    ));
                }
                members
            }
            Entry::ChildSuspended { effect, approvals } => vec![
                (
                    "approvals",
                    Cow::Owned(protocol::approvals_json(approvals).into()),
                ),
                ("effect", count(effect)),
            ],
            Entry::CloseChild { effect, run_id } => {
                vec![("effect", count(effect)), ("run_id", text(run_id))]
            }
            Entry::ChildCreated { effect } => vec![("effect", count(effect))],
            Entry::HandedOff { call_id, to } => {
                vec![("call_id", text(call_id)), ("to", text(to))]
            }
        }
    }

    fn event_members(&self) -> Members<'a> {
        match *self {
            Entry::ModelResponded {
                effect,
                stop,
                usage,
                ..
            } => {
                let mut members = vec![("effect", count(effect))];
                if let Some(stop) = stop {
                    members.push(("stop", text(stop.wire_name())));
                }
                if let Some(usage) = usage {
                    members.push(("usage", Cow::Owned(usage_json(&usage).into())));
                }
                members
            }
            Entry::ModelFailed {
                effect, failure, ..
            } => failure_members(effect, failure),
            Entry::ToolReturned { effect, outcome } => vec![
                ("effect", count(effect)),
                (
                    "error",
                    Cow::Owned(matches!(outcome, ToolOutcome::Error { .. }).to_string()),
                ),
            ],
            Entry::ApprovalDecided {
                effect, approved, ..
            } => vec![
                ("approved", Cow::Owned(approved.to_string())),
                ("effect", count(effect)),
            ],
            Entry::ModelCalled(Some(ref call)) => {
                let mut members = self.payload();
                members.push(("provider", text(call.provider.wire_name())));
                members
            }
            Entry::WorkflowStarted { .. }
            | Entry::RunStarted { .. }
            | Entry::RunCompleted { .. }
            | Entry::CloseRequested { .. } => Vec::new(),
            Entry::RunContinued
            | Entry::RedactionFailed { .. }
            | Entry::ModelCalled(None)
            | Entry::ToolCalled { .. }
            | Entry::ApprovalRequested { .. }
            | Entry::ToolDenied { .. }
            | Entry::HistoryTrimmed(_)
            | Entry::RunSuspended(_)
            | Entry::RunStopped { .. }
            | Entry::StepStarted { .. }
            | Entry::BranchTaken { .. }
            | Entry::ChildStarted { .. }
            | Entry::ChildSuspended { .. }
            | Entry::CloseChild { .. }
            | Entry::ChildCreated { .. }
            | Entry::HandedOff { .. } => self.payload(),
            Entry::ChildReturned { effect, outcome } => returned_members(effect, outcome),
        }
    }

    fn type_name(&self) -> &'static str {
        match self {
            Entry::WorkflowStarted { .. } | Entry::RunStarted { .. } => "run_started",
            Entry::ModelResponded { .. } => "model_responded",
            Entry::ModelFailed { .. } => "model_failed",
            Entry::ToolReturned { .. } => "tool_returned",
            Entry::ApprovalDecided { .. } => "approval_decided",
            Entry::RunContinued => "run_continued",
            Entry::CloseRequested { .. } => "close_requested",
            Entry::RedactionFailed { .. } => "redaction_failed",
            Entry::ModelCalled(_) => "model_called",
            Entry::ToolCalled { .. } => "tool_called",
            Entry::ApprovalRequested { .. } => "approval_requested",
            Entry::ToolDenied { .. } => "tool_denied",
            Entry::RunCompleted { .. } => "run_completed",
            Entry::HistoryTrimmed(_) => "history_trimmed",
            Entry::RunSuspended(_) => "run_suspended",
            Entry::RunStopped { .. } => "run_stopped",
            Entry::StepStarted { .. } => "step_started",
            Entry::BranchTaken { .. } => "branch_taken",
            Entry::ChildStarted { .. } => "child_started",
            Entry::ChildReturned { .. } => "child_returned",
            Entry::ChildSuspended { .. } => "child_suspended",
            Entry::CloseChild { .. } => "close_child",
            Entry::ChildCreated { .. } => "child_created",
            Entry::HandedOff { .. } => "handed_off",
        }
    }
}

fn failure_members<'a>(effect: u64, failure: &'a Failure) -> Members<'a> {
    let mut members = vec![
        ("class", text(failure.class.wire_name())),
        ("effect", count(effect)),
    ];
    if let Some(code) = &failure.code {
        members.push(("code", text(code)));
    }
    if let Some(status) = failure.status {
        members.push(("status", count(u64::from(status))));
    }
    if let Some(usage) = &failure.usage {
        members.push(("usage", Cow::Owned(usage_json(usage).into())));
    }
    members
}

fn returned_members<'a>(effect: u64, outcome: &ChildOutcome) -> Members<'a> {
    let mut members = vec![
        ("effect", count(effect)),
        ("status", text(outcome.status().wire_name())),
    ];
    if let Some(code) = outcome.code() {
        members.push(("code", text(code)));
    }
    members
}

fn actor_members<'a>(actor: Option<&str>) -> Members<'a> {
    actor
        .map(|actor| ("actor", text(actor)))
        .into_iter()
        .collect()
}

fn stop_members<'a>(reason: StopReason, tool: Option<&str>, step: Option<&str>) -> Members<'a> {
    let mut members = vec![("reason", text(reason.wire_name()))];
    if let Some(step) = step {
        members.push((STEP, text(step)));
    }
    if let Some(tool) = tool {
        members.push(("tool", text(tool)));
    }
    members
}

pub fn usage_json(usage: &Usage) -> Canonical {
    let input_tokens = usage.input_tokens.to_string();
    let output_tokens = usage.output_tokens.to_string();
    canonical::sparse_object(&[
        ("estimated", usage.estimated.then_some("true")),
        ("input_tokens", Some(input_tokens.as_str())),
        ("output_tokens", Some(output_tokens.as_str())),
    ])
}

fn text<'a>(value: &str) -> Cow<'a, str> {
    Cow::Owned(canonical::string(value).into())
}

fn count<'a>(value: u64) -> Cow<'a, str> {
    Cow::Owned(value.to_string())
}

fn tool_error(message: &str) -> Canonical {
    canonical::object(&[("message", canonical::string(message).as_str())])
}

#[cfg(test)]
mod tests {
    use super::{Decision, Decisions, Recorded, Versioned, parse_entry};
    use crate::policy::{Reason, StopReason};

    fn decision(entry: &str) -> Decision {
        match parse_entry(entry, 1) {
            Ok(Versioned {
                recorded: Recorded::Decision(decision),
                ..
            }) => decision,
            Ok(_) => panic!("{entry} parses to an input"),
            Err(error) => panic!("{entry} is rejected: {}", error.message),
        }
    }

    #[test]
    fn recorded_decisions_parse_to_typed_values() {
        let cases = [
            (
                r#"{"attempt":2,"delay_ms":250,"model":"m1","seq":1,"type":"model_called","v":1}"#,
                Decision::ModelCalled {
                    attempt: Some(2),
                    delay_ms: Some(250),
                    model: Some("m1".to_owned()),
                },
            ),
            (
                r#"{"seq":1,"type":"model_called","v":1}"#,
                Decision::ModelCalled {
                    attempt: None,
                    delay_ms: None,
                    model: None,
                },
            ),
            (
                r#"{"dropped":2,"from_seq":3,"seq":1,"to_seq":5,"type":"history_trimmed","v":1}"#,
                Decision::HistoryTrimmed {
                    dropped: 2,
                    from_seq: Some(3),
                    to_seq: Some(5),
                },
            ),
            (
                r#"{"dropped":0,"seq":1,"type":"history_trimmed","v":1}"#,
                Decision::HistoryTrimmed {
                    dropped: 0,
                    from_seq: None,
                    to_seq: None,
                },
            ),
            (
                r#"{"reason":"budget_steps","seq":1,"type":"run_stopped","v":1}"#,
                Decision::Stopped(StopReason::BudgetSteps),
            ),
            (
                r#"{"reason":"made_up","seq":1,"type":"run_stopped","v":1}"#,
                Decision::Other,
            ),
            (
                r#"{"reason":"models_exhausted","seq":1,"type":"run_suspended","v":1}"#,
                Decision::Suspended(Reason::ModelsExhausted),
            ),
            (
                r#"{"reason":"made_up","seq":1,"type":"run_suspended","v":1}"#,
                Decision::Other,
            ),
        ];

        for (entry, expected) in cases {
            assert_eq!(decision(entry), expected, "{entry}");
        }
    }

    #[test]
    fn decisions_are_addressed_by_their_journal_seq() {
        let recorded = [
            Decision::Stopped(StopReason::BudgetSteps),
            Decision::Suspended(Reason::Refused),
        ];
        let decisions = Decisions::starting_at(7, &recorded);

        assert_eq!(decisions.at(6), None);
        assert_eq!(decisions.at(7), Some(&recorded[0]));
        assert_eq!(decisions.at(8), Some(&recorded[1]));
        assert_eq!(decisions.at(9), None);
        assert_eq!(decisions.from(6), &[]);
        assert_eq!(decisions.from(7), &recorded);
        assert_eq!(decisions.from(8), &recorded[1..]);
        assert_eq!(decisions.from(9), &[]);
        assert_eq!(Decisions::NONE.at(0), None);
    }
}
