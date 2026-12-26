use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use crate::canonical::{self, Canonical};
use crate::closing::{
    ALREADY_CLOSING, ALREADY_FINISHED, Closing, ClosingEffect, Stopping, Terminal,
};
use crate::journal::{Caller, Decisions, Entry};
use crate::permissions::{Permissions, Target, check_deny_rules, parse_permissions};
use crate::policy::{self, StopReason, Used};
use crate::protocol::{
    AGENT_NAME_TOKEN, Agent, Approval, ChildOutcome, ChildResult, ChildStatus, Close, CoreError,
    ErrorKind, Fields, Input, Mode, Path, RedactionFailed, Session, TokenRule, ToolOutcome,
    ToolResult, ToolSpec, UNKNOWN_AGENT, WorkflowStart, input_type, invalid_input, not_outstanding,
    unexpected,
};
use crate::redact::{Pointer, Secrets, array_index};
use crate::run::{Origin, Status, interrupted_result};
use crate::runtime::{Budgets, PAYLOAD_DEPTH_MAX, check_depth, parse_input_budgets};
use crate::schema::{Schema, check_args, check_schema};
use crate::step::{CHILD_RUN, Step, StepBuilder, ToolEffect, effect_key};
use crate::tool_check::{ToolCheck, Verdict, tool_verdict};
use crate::tree::{self, Allotment, Child, ChildStart, STEP_CHILD_DEPTH, Tree};

const MAX_FOR_EACH_ITEMS: usize = 100;
const MAX_OUTPUT_BYTES: usize = 256 * 1024;
const MAX_STATE_BYTES: usize = 1024 * 1024;
const INPUT_KEY: &str = "input";
const ITEM_KEY: &str = "item";
const OBJECT_BRACES_BYTES: usize = 2;
const INVALID_ARGUMENTS: &str = "invalid_arguments";
const TOOL_DENIED: &str = "tool_denied";
const TOOL_ERROR: &str = "tool_error";
const STEP_OUTPUT_TOO_LARGE: &str = "step_output_too_large";
const STEP_OUTPUT_LEAVES_ARRAY: &str = "step_output_leaves_array";
const FOR_EACH_ITEMS_NOT_ARRAY: &str = "for_each_items_not_array";
const FOR_EACH_TOO_MANY_ITEMS: &str = "for_each_too_many_items";
const NO_SUCH_INPUT: &str = "a workflow run accepts no such input";
const STEP_CHILD_HOPS: u8 = 0;
const STEP_KEY: &str = "step";
const MAX_STEPS: usize = 100;
const MAX_NESTING: usize = 4;
const DEFAULT_MAX_CONCURRENCY: u8 = 8;
const MAX_CONCURRENCY: std::ops::RangeInclusive<u8> = 1..=64;
const ON_FAILURE_RULE: &str = "must be fail_fast or collect";
const STEP_ID_TOKEN: TokenRule = TokenRule::new(48, "_-");
const DUPLICATE_STEP_ID: &str = "duplicate step id";
const KIND_RULE: &str = "must be agent, tool, branch, parallel or for_each";
const WORKFLOW_TOOL_RULE: &str = "must name a tool of the workflow";
const STATE_POINTER_RULE: &str = "must be a JSON Pointer without * segments";
const NO_STEPS: &str = "must not be empty";
const STEPS_KEY: &str = "steps";

#[derive(Debug, PartialEq, Eq)]
pub struct WorkflowDef {
    pub name: String,
    pub steps: Vec<StepDef>,
    pub max_concurrency: u8,
    pub on_failure: OnFailure,
    pub output: Option<Pointer>,
    pub budgets: Budgets,
    pub permissions: Option<Box<Permissions>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnFailure {
    FailFast,
    Collect,
}

#[derive(Debug, PartialEq, Eq)]
pub enum StepDef {
    Agent {
        id: String,
        agent: String,
        input: Pointer,
        output: Pointer,
    },
    Tool {
        id: String,
        tool: String,
        input: Pointer,
        output: Pointer,
    },
    Branch {
        id: String,
        cases: Vec<Case>,
        default: Vec<StepDef>,
    },
    Parallel {
        id: String,
        steps: Vec<StepDef>,
        output: Pointer,
    },
    ForEach {
        id: String,
        items: Pointer,
        step: Box<StepDef>,
        output: Pointer,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Case {
    pub when: Schema,
    pub when_json: Canonical,
    pub at: Pointer,
    pub steps: Vec<StepDef>,
}

impl OnFailure {
    fn wire_name(self) -> &'static str {
        match self {
            OnFailure::FailFast => "fail_fast",
            OnFailure::Collect => "collect",
        }
    }

    fn from_wire_name(text: &str) -> Option<OnFailure> {
        [OnFailure::FailFast, OnFailure::Collect]
            .into_iter()
            .find(|mode| mode.wire_name() == text)
    }
}

impl WorkflowDef {
    pub(crate) fn step_agents(&self) -> BTreeSet<&str> {
        let mut agents = BTreeSet::new();
        collect_step_agents(&self.steps, &mut agents);
        agents
    }

    pub(crate) fn resolved_json(&self, written: &Value) -> Canonical {
        let mut resolved = written.clone();
        resolved["budgets"] = self.budgets.to_value();
        resolved["max_concurrency"] = self.max_concurrency.into();
        resolved["on_failure"] = self.on_failure.wire_name().into();
        canonical::encode(&resolved)
    }
}

fn collect_step_agents<'d>(steps: &'d [StepDef], agents: &mut BTreeSet<&'d str>) {
    for step in steps {
        match step {
            StepDef::Agent { agent, .. } => {
                agents.insert(agent);
            }
            StepDef::Tool { .. } => {}
            StepDef::Branch { cases, default, .. } => {
                for case in cases {
                    collect_step_agents(&case.steps, agents);
                }
                collect_step_agents(default, agents);
            }
            StepDef::Parallel { steps, .. } => collect_step_agents(steps, agents),
            StepDef::ForEach { step, .. } => {
                collect_step_agents(std::slice::from_ref(step), agents);
            }
        }
    }
}

pub fn parse_workflow(
    value: &Value,
    path: &Path,
    agents: &BTreeMap<String, Agent>,
    tools: &[String],
) -> Result<WorkflowDef, CoreError> {
    let names = KnownNames {
        agent: &|name| agents.contains_key(name),
        tool: &|name| tools.iter().any(|known| known == name),
    };
    parse_workflow_naming(value, path, &names)
}

pub(crate) struct KnownNames<'a> {
    pub(crate) agent: &'a dyn Fn(&str) -> bool,
    pub(crate) tool: &'a dyn Fn(&str) -> bool,
}

pub(crate) fn parse_workflow_naming(
    value: &Value,
    path: &Path,
    names: &KnownNames,
) -> Result<WorkflowDef, CoreError> {
    load(value, path, names).map_err(|error| CoreError {
        kind: ErrorKind::InvalidWorkflow,
        ..error
    })
}

fn load(value: &Value, path: &Path, names: &KnownNames) -> Result<WorkflowDef, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&[
        "budgets",
        "max_concurrency",
        "name",
        "on_failure",
        "output",
        "permissions",
        STEPS_KEY,
    ])?;
    let name = fields.token("name", &AGENT_NAME_TOKEN)?;
    let steps_path = path.key(STEPS_KEY);
    let step_values = fields.array(STEPS_KEY)?;
    if step_values.is_empty() {
        return Err(invalid_input(&steps_path, NO_STEPS));
    }
    let mut loader = Loader {
        names,
        count: 0,
        ids: BTreeSet::new(),
    };
    let steps = loader.steps(step_values, &steps_path, 0)?;
    Ok(WorkflowDef {
        name: name.to_owned(),
        steps,
        max_concurrency: parse_max_concurrency(&fields)?,
        on_failure: parse_on_failure(&fields)?,
        output: optional_pointer(&fields, "output")?,
        budgets: parse_input_budgets(&fields)?,
        permissions: parse_granted(&fields, names.tool)?.map(Box::new),
    })
}

fn parse_max_concurrency(fields: &Fields) -> Result<u8, CoreError> {
    let Some(cap) = fields.optional_u64("max_concurrency")? else {
        return Ok(DEFAULT_MAX_CONCURRENCY);
    };
    u8::try_from(cap)
        .ok()
        .filter(|cap| MAX_CONCURRENCY.contains(cap))
        .ok_or_else(|| {
            invalid_input(
                &fields.path.key("max_concurrency"),
                &format!(
                    "must be {} to {}",
                    MAX_CONCURRENCY.start(),
                    MAX_CONCURRENCY.end()
                ),
            )
        })
}

fn parse_on_failure(fields: &Fields) -> Result<OnFailure, CoreError> {
    let Some(text) = fields.optional_string("on_failure")? else {
        return Ok(OnFailure::FailFast);
    };
    OnFailure::from_wire_name(text)
        .ok_or_else(|| invalid_input(&fields.path.key("on_failure"), ON_FAILURE_RULE))
}

fn parse_granted(
    fields: &Fields,
    is_tool: &dyn Fn(&str) -> bool,
) -> Result<Option<Permissions>, CoreError> {
    let Some(value) = fields.optional("permissions") else {
        return Ok(None);
    };
    let path = fields.path.key("permissions");
    let permissions = parse_permissions(value, &path)?;
    check_deny_rules(&permissions, &path, |target| match target {
        Target::Tool(name) => (!is_tool(name)).then_some(WORKFLOW_TOOL_RULE),
        Target::Server(_) => None,
    })?;
    Ok(Some(permissions))
}

fn state_pointer(text: &str, path: &Path) -> Result<Pointer, CoreError> {
    let pointer = Pointer::parse(text)
        .filter(|pointer| !pointer.has_wildcard())
        .ok_or_else(|| invalid_input(path, STATE_POINTER_RULE))?;
    if pointer.tokens().count() > PAYLOAD_DEPTH_MAX {
        return Err(invalid_input(
            path,
            &format!("must have at most {PAYLOAD_DEPTH_MAX} segments"),
        ));
    }
    Ok(pointer)
}

fn required_pointer(fields: &Fields, key: &'static str) -> Result<Pointer, CoreError> {
    state_pointer(fields.string(key)?, &fields.path.key(key))
}

fn optional_pointer(fields: &Fields, key: &'static str) -> Result<Option<Pointer>, CoreError> {
    fields
        .optional_string(key)?
        .map(|text| state_pointer(text, &fields.path.key(key)))
        .transpose()
}

fn output_pointer(fields: &Fields, id: &str) -> Result<Pointer, CoreError> {
    Ok(optional_pointer(fields, "output")?.unwrap_or_else(|| Pointer::of_keys(&[STEPS_KEY, id])))
}

struct Loader<'a> {
    names: &'a KnownNames<'a>,
    count: usize,
    ids: BTreeSet<String>,
}

impl Loader<'_> {
    fn steps(
        &mut self,
        values: &[Value],
        path: &Path,
        enclosing: usize,
    ) -> Result<Vec<StepDef>, CoreError> {
        values
            .iter()
            .enumerate()
            .map(|(index, value)| self.step(value, &path.index(index), enclosing))
            .collect()
    }

    fn step(&mut self, value: &Value, path: &Path, enclosing: usize) -> Result<StepDef, CoreError> {
        self.count += 1;
        if self.count > MAX_STEPS {
            return Err(invalid_input(
                path,
                &format!("exceeds {MAX_STEPS} steps in total"),
            ));
        }
        let fields = Fields::of(value, path)?;
        let kind = fields.string("kind")?;
        let id = fields.token("id", &STEP_ID_TOKEN)?;
        if !self.ids.insert(id.to_owned()) {
            return Err(invalid_input(&path.key("id"), DUPLICATE_STEP_ID));
        }
        let container = enclosing + 1;
        if matches!(kind, "branch" | "parallel" | "for_each") && container > MAX_NESTING {
            return Err(invalid_input(
                path,
                &format!("nests steps more than {MAX_NESTING} levels deep"),
            ));
        }
        let id = id.to_owned();
        match kind {
            "agent" => {
                fields.reject_unknown(&["agent", "id", "input", "kind", "output"])?;
                let agent = fields.string("agent")?;
                if !(self.names.agent)(agent) {
                    return Err(invalid_input(&path.key("agent"), UNKNOWN_AGENT));
                }
                Ok(StepDef::Agent {
                    agent: agent.to_owned(),
                    input: required_pointer(&fields, "input")?,
                    output: output_pointer(&fields, &id)?,
                    id,
                })
            }
            "tool" => {
                fields.reject_unknown(&["id", "input", "kind", "output", "tool"])?;
                let tool = fields.string("tool")?;
                if !(self.names.tool)(tool) {
                    return Err(invalid_input(&path.key("tool"), WORKFLOW_TOOL_RULE));
                }
                Ok(StepDef::Tool {
                    tool: tool.to_owned(),
                    input: required_pointer(&fields, "input")?,
                    output: output_pointer(&fields, &id)?,
                    id,
                })
            }
            "branch" => {
                fields.reject_unknown(&["cases", "default", "id", "kind"])?;
                let cases_path = path.key("cases");
                let cases = fields
                    .array("cases")?
                    .iter()
                    .enumerate()
                    .map(|(index, case)| self.case(case, &cases_path.index(index), container))
                    .collect::<Result<Vec<_>, _>>()?;
                let default =
                    self.steps(fields.array("default")?, &path.key("default"), container)?;
                Ok(StepDef::Branch { id, cases, default })
            }
            "parallel" => {
                fields.reject_unknown(&["id", "kind", "output", STEPS_KEY])?;
                let steps =
                    self.steps(fields.array(STEPS_KEY)?, &path.key(STEPS_KEY), container)?;
                Ok(StepDef::Parallel {
                    steps,
                    output: output_pointer(&fields, &id)?,
                    id,
                })
            }
            "for_each" => {
                fields.reject_unknown(&["id", "items", "kind", "output", "step"])?;
                let items = required_pointer(&fields, "items")?;
                let step = self.step(fields.required("step")?, &path.key("step"), container)?;
                Ok(StepDef::ForEach {
                    items,
                    step: Box::new(step),
                    output: output_pointer(&fields, &id)?,
                    id,
                })
            }
            _ => Err(invalid_input(&path.key("kind"), KIND_RULE)),
        }
    }

    fn case(&mut self, value: &Value, path: &Path, enclosing: usize) -> Result<Case, CoreError> {
        let fields = Fields::of(value, path)?;
        fields.reject_unknown(&["at", STEPS_KEY, "when"])?;
        let when = fields.required("when")?;
        Ok(Case {
            when: check_schema(when, &path.key("when"))?,
            when_json: canonical::encode(when),
            at: optional_pointer(&fields, "at")?.unwrap_or_else(|| Pointer::of_keys(&[])),
            steps: self.steps(fields.array(STEPS_KEY)?, &path.key(STEPS_KEY), enclosing)?,
        })
    }
}

pub(crate) struct WorkflowRun {
    version: u64,
    tenant: Option<String>,
    run_id: String,
    secrets: Secrets,
    capture_content: bool,
    next_seq: u64,
    plan: Plan,
    live: Live,
    root: Sequence,
    phase: Phase,
}

pub(crate) enum WorkflowInput {
    ToolResult(ToolResult),
    RedactionFailed(RedactionFailed),
    Approval(Approval),
    ChildResult(ChildResult),
    Close(Close),
}

struct Plan {
    definition: WorkflowDef,
    tools: BTreeMap<String, Tool>,
}

struct Tool {
    spec: ToolSpec,
    check: ToolCheck,
}

struct Live {
    state: Value,
    state_bytes: usize,
    flights: BTreeMap<u64, Flight>,
    admitted: Vec<Flight>,
    held: Vec<Flight>,
    used: Used,
    dispatched: BTreeMap<String, u64>,
    tree: Tree,
}

struct Flight {
    fans: Vec<usize>,
    items: Vec<usize>,
    step: String,
    work: Work,
}

enum Work {
    Tool {
        tool: String,
        arguments: Canonical,
        awaits: ToolEffect,
    },
    Agent {
        agent: String,
        input: String,
        suspended: bool,
    },
}

enum Phase {
    Running,
    Completed { output: String },
    Stopped { reason: StopReason },
    Closing(Closing<Flight>),
}

enum Node {
    Flying,
    Branch {
        case: Option<usize>,
        steps: Sequence,
    },
    Fan(Fan),
    Item {
        frame: Frame,
        step: Box<Option<Node>>,
    },
}

struct Frame {
    item: Value,
    item_bytes: usize,
    written: Value,
    written_bytes: usize,
}

struct View<'v> {
    state: &'v Value,
    frames: &'v [Frame],
}

#[derive(Default)]
struct Sequence {
    next: usize,
    current: Box<Option<Node>>,
    last: Option<Pointer>,
}

struct Fan {
    results: Vec<Value>,
    open: BTreeMap<usize, Node>,
    next: usize,
    unopened_items: Vec<Value>,
}

struct Failure {
    code: String,
    step: String,
}

enum Share {
    Granted(Vec<Allotment>),
    Held,
    Refused(StopReason),
}

type Outcome = Result<Option<Pointer>, Failure>;

type Yield = Result<Value, Failure>;

struct Landed {
    value: Value,
    bytes: usize,
}

struct Delivery<'f> {
    fans: &'f [usize],
    result: Result<Landed, String>,
}

struct Scheduler<'r, 'j> {
    plan: &'r Plan,
    live: &'r mut Live,
    step: &'r mut StepBuilder<'j>,
    free: usize,
    fans: Vec<usize>,
    items: Vec<usize>,
    frames: Vec<Frame>,
}

impl WorkflowRun {
    pub(crate) fn begin(
        origin: Origin,
        start: WorkflowStart,
        secrets: Secrets,
    ) -> (WorkflowRun, Step) {
        let mut step = StepBuilder::new(
            0,
            origin.version,
            origin.session.capture_content,
            Decisions::NONE,
        );
        step.entry(Entry::WorkflowStarted {
            workflow: &start.definition_json,
            agents: origin.agents_json.as_ref(),
            tools: &start.tools_json,
            mcp_servers: &start.mcp_servers,
            memory_namespace: origin.tree.memory_namespace.as_deref(),
            input: &start.input,
            run_id: &origin.run_id,
            tenant: origin.tenant.as_deref(),
        });
        let state = Value::Object(Map::from_iter([
            (INPUT_KEY.to_owned(), start.input.to_value()),
            (STEPS_KEY.to_owned(), json!({})),
        ]));
        let tools = start
            .tools
            .into_iter()
            .map(|spec| {
                let check = ToolCheck::of(&spec);
                (spec.name.clone(), Tool { spec, check })
            })
            .collect();
        let mut workflow = WorkflowRun {
            version: origin.version,
            tenant: origin.tenant,
            run_id: origin.run_id,
            secrets,
            capture_content: origin.session.capture_content,
            next_seq: 0,
            plan: Plan {
                definition: start.definition,
                tools,
            },
            live: Live {
                state_bytes: canonical_bytes(&state),
                state,
                flights: BTreeMap::new(),
                admitted: Vec::new(),
                held: Vec::new(),
                used: Used {
                    steps: 0,
                    model_calls: 0,
                    tokens: 0,
                },
                dispatched: BTreeMap::new(),
                tree: origin.tree,
            },
            root: Sequence::default(),
            phase: Phase::Running,
        };
        workflow.pump(&mut step, None);
        let step = step.finish(&mut workflow.next_seq);
        (workflow, step)
    }

    pub(crate) fn adopt(&mut self, session: Session) {
        self.secrets = Secrets::new(session.secrets);
        self.capture_content = session.capture_content;
    }

    pub(crate) fn version(&self) -> u64 {
        self.version
    }

    pub(crate) fn secrets(&self) -> &Secrets {
        &self.secrets
    }

    pub(crate) fn marks(&self, tool_call: u64) -> &[Pointer] {
        match self.live.flights.get(&tool_call) {
            Some(Flight {
                work:
                    Work::Tool {
                        tool,
                        awaits: ToolEffect::ToolCall,
                        ..
                    },
                ..
            }) => &self.plan.tools[tool.as_str()].spec.redact,
            _ => &[],
        }
    }

    pub(crate) fn status(&self) -> Status {
        match &self.phase {
            Phase::Running if self.live.flights.values().any(Flight::runs) => Status::Running,
            Phase::Running => Status::Suspended,
            Phase::Closing { .. } => Status::Running,
            Phase::Completed { .. } => Status::Completed,
            Phase::Stopped { .. } => Status::Stopped,
        }
    }

    pub(crate) fn result(&self) -> Canonical {
        let children = self.live.tree.children_json();
        let output = match &self.phase {
            Phase::Completed { output } => Some(canonical::string(output)),
            _ => None,
        };
        let reason = match &self.phase {
            Phase::Stopped { reason } => Some(canonical::string(reason.wire_name())),
            _ => None,
        };
        let usage = canonical::object(&[("input_tokens", "0"), ("output_tokens", "0")]);
        canonical::sparse_object(&[
            ("children", children.as_ref().map(Canonical::as_str)),
            ("output", output.as_ref().map(Canonical::as_str)),
            ("reason", reason.as_ref().map(Canonical::as_str)),
            ("usage", Some(usage.as_str())),
        ])
    }

    pub(crate) fn outstanding_effects(&self) -> Vec<u64> {
        match &self.phase {
            Phase::Closing(closing) => closing.outstanding_effects(),
            _ => self.live.flights.keys().copied().collect(),
        }
    }

    pub(crate) fn interrupt_journaled_calls(&mut self, journal_len: u64) {
        for (_, flight) in self.live.flights.range_mut(..journal_len) {
            if let Work::Tool { tool, awaits, .. } = &mut flight.work
                && *awaits == ToolEffect::ToolCall
                && self.plan.tools[tool.as_str()].spec.at_most_once
            {
                *awaits = ToolEffect::Interrupted;
            }
        }
    }

    pub(crate) fn effect_json(&self, seq: u64) -> Canonical {
        if let Some(flight) = self.live.flights.get(&seq) {
            return self.flight_json(flight, seq);
        }
        let Phase::Closing(closing) = &self.phase else {
            panic!("effect {seq} is not outstanding");
        };
        match closing.effect(&self.live.tree, seq) {
            ClosingEffect::Child(flight) => self.flight_json(flight, seq),
            ClosingEffect::CloseChild(close) => close,
        }
    }

    fn flight_json(&self, flight: &Flight, seq: u64) -> Canonical {
        let key = canonical::string(&effect_key(self.tenant.as_deref(), &self.run_id, seq));
        let seq_text = seq.to_string();
        match &flight.work {
            Work::Tool {
                tool,
                arguments,
                awaits,
            } => {
                let mcp = match awaits {
                    ToolEffect::ToolCall => {
                        self.plan.tools[tool.as_str()].check.mcp_json(arguments)
                    }
                    ToolEffect::Interrupted
                    | ToolEffect::ApprovalRequest
                    | ToolEffect::ChildRun => None,
                };
                canonical::sparse_object(&[
                    ("arguments", Some(arguments.as_str())),
                    (
                        "call_id",
                        Some(canonical::string(&flight.call_id()).as_str()),
                    ),
                    ("key", Some(key.as_str())),
                    ("mcp", mcp.as_ref().map(Canonical::as_str)),
                    ("seq", Some(seq_text.as_str())),
                    ("tool", Some(canonical::string(tool).as_str())),
                    ("type", Some(canonical::string(awaits.wire_name()).as_str())),
                ])
            }
            Work::Agent { agent, input, .. } => {
                let tree = &self.live.tree;
                let child = tree.child(seq);
                let start = tree::child_start(
                    &tree.members,
                    &ChildStart {
                        parent: &self.run_id,
                        tenant: self.tenant.as_deref(),
                        memory_namespace: tree.memory_namespace.as_deref(),
                        effect: seq,
                        depth: STEP_CHILD_DEPTH,
                        hops: STEP_CHILD_HOPS,
                        agent,
                        input,
                        seed: None,
                        allotment: child.held,
                    },
                );
                canonical::object(&[
                    ("key", key.as_str()),
                    ("mode", canonical::string(Mode::Step.wire_name()).as_str()),
                    ("run_id", canonical::string(&child.run_id).as_str()),
                    ("seq", seq_text.as_str()),
                    ("start", start.as_str()),
                    (STEP_KEY, canonical::string(&flight.step).as_str()),
                    ("type", canonical::string(CHILD_RUN).as_str()),
                ])
            }
        }
    }

    pub(crate) fn validate(&self, input: Input) -> Result<WorkflowInput, CoreError> {
        match input {
            Input::ToolResult(result) => {
                self.expect_tool_flight(result.effect, ToolEffect::ToolCall)?;
                if let ToolOutcome::Output(output) = &result.outcome {
                    check_depth(output.depth(), &Path::Root.key("output"))?;
                }
                Ok(WorkflowInput::ToolResult(result))
            }
            Input::ToolInterrupted(effect) => {
                self.expect_tool_flight(effect, ToolEffect::Interrupted)?;
                Ok(WorkflowInput::ToolResult(interrupted_result(effect)))
            }
            Input::RedactionFailed(failed) => {
                self.expect_tool_flight(failed.effect, ToolEffect::ToolCall)?;
                Ok(WorkflowInput::RedactionFailed(failed))
            }
            Input::Approval(approval) => {
                self.expect_tool_flight(approval.effect, ToolEffect::ApprovalRequest)?;
                Ok(WorkflowInput::Approval(approval))
            }
            Input::ChildResult(result) => {
                if !self.has_live_child(result.effect) {
                    return Err(not_outstanding(result.effect, CHILD_RUN));
                }
                Ok(WorkflowInput::ChildResult(result))
            }
            Input::Close(close) => match self.phase {
                Phase::Completed { .. } | Phase::Stopped { .. } => {
                    Err(unexpected(ALREADY_FINISHED.to_owned()))
                }
                Phase::Closing(_) => Err(unexpected(ALREADY_CLOSING.to_owned())),
                Phase::Running => Ok(WorkflowInput::Close(close)),
            },
            other => Err(unexpected(format!(
                "{}: {NO_SUCH_INPUT}",
                input_type(&other)
            ))),
        }
    }

    fn expect_tool_flight(&self, effect: u64, awaited: ToolEffect) -> Result<(), CoreError> {
        match self.live.flights.get(&effect) {
            Some(Flight {
                work: Work::Tool { awaits, .. },
                ..
            }) if *awaits == awaited => Ok(()),
            _ => Err(not_outstanding(effect, awaited.wire_name())),
        }
    }

    fn has_live_child(&self, effect: u64) -> bool {
        match &self.phase {
            Phase::Closing(closing) => closing.position_of(effect).is_some(),
            _ => matches!(
                self.live.flights.get(&effect),
                Some(Flight {
                    work: Work::Agent { .. },
                    ..
                })
            ),
        }
    }

    pub(crate) fn apply(&mut self, input: WorkflowInput) -> Step {
        let mut step = StepBuilder::new(
            self.next_seq,
            self.version,
            self.capture_content,
            Decisions::NONE,
        );
        match input {
            WorkflowInput::ToolResult(result) => {
                step.entry(Entry::ToolReturned {
                    effect: result.effect,
                    outcome: &result.outcome,
                });
                let flight = self.take_flight(result.effect);
                let landed = match result.outcome {
                    ToolOutcome::Output(output) => Ok(Landed {
                        bytes: output.as_str().len(),
                        value: output.to_value(),
                    }),
                    ToolOutcome::Error { .. } => Err(TOOL_ERROR.to_owned()),
                };
                self.pump(&mut step, Some(flight.delivery(landed)));
            }
            WorkflowInput::Approval(approval) => {
                step.entry(Entry::ApprovalDecided {
                    effect: approval.effect,
                    approved: approval.approved,
                    reason: approval.reason.as_deref(),
                    actor: approval.actor.as_deref(),
                });
                let mut flight = self.take_flight(approval.effect);
                if approval.approved {
                    let call_id = flight.call_id();
                    let Work::Tool { tool, awaits, .. } = &mut flight.work else {
                        panic!("only a tool step requests an approval");
                    };
                    *awaits = ToolEffect::ToolCall;
                    let effect = step.effect(Entry::ToolCalled {
                        call_id: &call_id,
                        tool,
                    });
                    self.live.flights.insert(effect, flight);
                } else {
                    self.pump(
                        &mut step,
                        Some(flight.delivery(Err(TOOL_DENIED.to_owned()))),
                    );
                }
            }
            WorkflowInput::RedactionFailed(failed) => {
                let flight = self.take_flight(failed.effect);
                step.entry(Entry::RedactionFailed {
                    effect: failed.effect,
                    call_id: &flight.call_id(),
                    pointer: &failed.pointer,
                });
                let Work::Tool { tool, .. } = flight.work else {
                    panic!("only a tool step returns an output to redact");
                };
                self.stop(
                    &mut step,
                    Terminal {
                        reason: StopReason::RedactionFailed,
                        tool: Some(tool),
                        step: None,
                    },
                );
            }
            WorkflowInput::ChildResult(result) => self.record_child_result(&mut step, result),
            WorkflowInput::Close(close) => {
                step.entry(Entry::CloseRequested {
                    actor: close.actor.as_deref(),
                });
                self.stop(&mut step, Terminal::of(StopReason::Closed));
            }
        }
        step.finish(&mut self.next_seq)
    }

    fn take_flight(&mut self, effect: u64) -> Flight {
        self.live
            .flights
            .remove(&effect)
            .unwrap_or_else(|| panic!("validate accepted effect {effect} as outstanding"))
    }

    fn record_child_result(&mut self, step: &mut StepBuilder, result: ChildResult) {
        let effect = result.effect;
        if let ChildOutcome::Suspended { approvals } = result.outcome {
            step.entry(Entry::ChildSuspended {
                effect,
                approvals: &approvals,
            });
            self.live.tree.suspend(effect, approvals);
            if let Some(Flight {
                work: Work::Agent { suspended, .. },
                ..
            }) = self.live.flights.get_mut(&effect)
            {
                *suspended = true;
            }
            return;
        }
        step.entry(Entry::ChildReturned {
            effect,
            outcome: &result.outcome,
        });
        self.live.tree.release(effect, result.outcome.status());
        if let Some(spent) = result.outcome.spent() {
            self.live.used = self.live.used.plus(spent);
        }
        if let Phase::Closing(closing) = &mut self.phase {
            if let Some(reason) = closing.settle(effect, step) {
                self.phase = Phase::Stopped { reason };
            }
            return;
        }
        let flight = self.take_flight(effect);
        let landed = match result.outcome {
            ChildOutcome::Completed { output, .. } => Ok(Landed {
                bytes: canonical::string(&output).as_str().len(),
                value: Value::String(output),
            }),
            ChildOutcome::Stopped { code, .. } | ChildOutcome::Refused { code } => Err(code),
            ChildOutcome::Suspended { .. } => {
                unreachable!("a suspended child keeps its step in flight")
            }
        };
        self.pump(step, Some(flight.delivery(landed)));
    }

    fn pump(&mut self, step: &mut StepBuilder, delivery: Option<Delivery>) {
        let cap = usize::from(self.plan.definition.max_concurrency);
        let mut scheduler = Scheduler {
            plan: &self.plan,
            free: cap.saturating_sub(self.live.flights.len() + self.live.held.len()),
            live: &mut self.live,
            step: &mut *step,
            fans: Vec::new(),
            items: Vec::new(),
            frames: Vec::new(),
        };
        let finished = scheduler.sequence(&self.plan.definition.steps, &mut self.root, delivery);
        match finished {
            None => self.launch(step),
            Some(Ok(yielded)) => self.complete(step, yielded),
            Some(Err(failure)) => self.stop(
                step,
                Terminal {
                    reason: StopReason::StepFailed,
                    tool: None,
                    step: Some(failure.step),
                },
            ),
        }
    }

    fn complete(&mut self, step: &mut StepBuilder, yielded: Option<Pointer>) {
        let pointer = self.plan.definition.output.as_ref().or(yielded.as_ref());
        let value = pointer
            .and_then(|pointer| lookup(&self.live.state, pointer))
            .unwrap_or(&Value::Null);
        let output: String = canonical::encode(value).into();
        step.entry(Entry::RunCompleted { output: &output });
        self.phase = Phase::Completed { output };
    }

    fn launch(&mut self, step: &mut StepBuilder) {
        let mut batch = std::mem::take(&mut self.live.held);
        batch.append(&mut self.live.admitted);
        let over_cap = policy::tool_cap_hit(
            &self.plan.definition.budgets,
            &self.live.dispatched,
            &batch.iter().filter_map(Flight::tool).collect::<Vec<_>>(),
        );
        if let Some(tool) = over_cap {
            let over_tool_cap = Terminal {
                reason: StopReason::BudgetToolCalls,
                tool: Some(tool),
                step: None,
            };
            return self.stop(step, over_tool_cap);
        }
        let mut granted = match self.allot(&batch) {
            Share::Granted(allotments) => Some(allotments.into_iter()),
            Share::Held => None,
            Share::Refused(reason) => return self.stop(step, Terminal::of(reason)),
        };
        for flight in batch {
            let effect = match &flight.work {
                Work::Tool { tool, awaits, .. } => {
                    *self.live.dispatched.entry(tool.clone()).or_default() += 1;
                    let call_id = flight.call_id();
                    step.effect(match awaits {
                        ToolEffect::ApprovalRequest => Entry::ApprovalRequested {
                            call_id: &call_id,
                            tool,
                        },
                        ToolEffect::ToolCall | ToolEffect::Interrupted | ToolEffect::ChildRun => {
                            Entry::ToolCalled {
                                call_id: &call_id,
                                tool,
                            }
                        }
                    })
                }
                Work::Agent { agent, .. } => {
                    let Some(allotments) = &mut granted else {
                        self.live.held.push(flight);
                        continue;
                    };
                    let effect = step.next_seq();
                    let run_id = tree::child_run_id(&self.run_id, effect);
                    step.effect(Entry::ChildStarted {
                        effect,
                        run_id: &run_id,
                        agent,
                        mode: Mode::Step,
                        caller: Caller::Step(&flight.step),
                    });
                    self.live.tree.reserve(Child {
                        effect,
                        run_id,
                        agent: agent.clone(),
                        mode: Mode::Step,
                        status: ChildStatus::Running,
                        approvals: Vec::new(),
                        held: allotments
                            .next()
                            .expect("every agent step of a batch has its allotment"),
                    });
                    effect
                }
            };
            step.entry(Entry::StepStarted {
                effect,
                step: &flight.step,
                item: &flight.items,
            });
            self.live.flights.insert(effect, flight);
        }
    }

    fn allot(&self, batch: &[Flight]) -> Share {
        let agents: Vec<&str> = batch.iter().filter_map(Flight::agent).collect();
        if agents.is_empty() {
            return Share::Granted(Vec::new());
        }
        let budgets = &self.plan.definition.budgets;
        let used = self.live.used;
        if let Some(reason) = policy::budget_stop(budgets, &used) {
            return Share::Refused(reason);
        }
        let reserved = self.live.tree.reserved;
        let committed = Used {
            steps: used.steps.saturating_add(reserved.steps),
            model_calls: used.model_calls.saturating_add(reserved.model_calls),
            tokens: used.tokens.saturating_add(reserved.tokens.unwrap_or(0)),
        };
        let shares: Result<Vec<Allotment>, StopReason> =
            match policy::budget_stop(budgets, &committed) {
                Some(reason) => Err(reason),
                None => agents
                    .iter()
                    .map(|&agent| {
                        tree::share(
                            budgets,
                            &used,
                            &reserved,
                            agents.len() as u64,
                            &self.live.tree.members[agent].budgets,
                        )
                    })
                    .collect(),
            };
        let child_is_live = self
            .live
            .flights
            .values()
            .any(|flight| flight.agent().is_some());
        match shares {
            Ok(allotments) => Share::Granted(allotments),
            Err(_) if child_is_live => Share::Held,
            Err(reason) => Share::Refused(reason),
        }
    }

    fn stop(&mut self, step: &mut StepBuilder, then: Terminal) {
        self.live.admitted.clear();
        self.live.held.clear();
        let running_children = std::mem::take(&mut self.live.flights)
            .into_iter()
            .filter(|(_, flight)| flight.agent().is_some());
        self.phase = match Closing::begin(step, &self.live.tree, then, running_children) {
            Stopping::Stopped(reason) => Phase::Stopped { reason },
            Stopping::Closing(closing) => Phase::Closing(closing),
        };
    }
}

impl Flight {
    fn call_id(&self) -> String {
        step_path(&self.step, &self.items)
    }

    fn delivery(&self, result: Result<Landed, String>) -> Delivery<'_> {
        Delivery {
            fans: &self.fans,
            result,
        }
    }

    fn tool(&self) -> Option<&str> {
        match &self.work {
            Work::Tool { tool, .. } => Some(tool),
            Work::Agent { .. } => None,
        }
    }

    fn agent(&self) -> Option<&str> {
        match &self.work {
            Work::Agent { agent, .. } => Some(agent),
            Work::Tool { .. } => None,
        }
    }

    fn runs(&self) -> bool {
        match self.work {
            Work::Tool { awaits, .. } => {
                matches!(awaits, ToolEffect::ToolCall | ToolEffect::Interrupted)
            }
            Work::Agent { suspended, .. } => !suspended,
        }
    }
}

impl Fan {
    fn of_steps(total: usize) -> Node {
        Node::Fan(Fan {
            results: vec![Value::Null; total],
            open: BTreeMap::new(),
            next: 0,
            unopened_items: Vec::new(),
        })
    }

    fn of_items(items: Vec<Value>) -> Node {
        Node::Fan(Fan {
            results: vec![Value::Null; items.len()],
            open: BTreeMap::new(),
            next: 0,
            unopened_items: items,
        })
    }

    fn unstarted_branch(&mut self, branches: Branches, index: usize) -> Option<Node> {
        match branches {
            Branches::Steps(_) => None,
            Branches::Items(_) => Some(Node::Item {
                frame: Frame::around(std::mem::take(&mut self.unopened_items[index])),
                step: Box::new(None),
            }),
        }
    }
}

impl Frame {
    fn around(item: Value) -> Frame {
        Frame {
            item_bytes: canonical_bytes(&item),
            item,
            written: json!({}),
            written_bytes: OBJECT_BRACES_BYTES,
        }
    }
}

impl<'v> View<'v> {
    fn read(&self, pointer: &Pointer) -> Option<Cow<'v, Value>> {
        let Some(frame) = self.frames.last() else {
            return self.written(pointer);
        };
        let mut tokens = pointer.tokens();
        match tokens.next() {
            Some(ITEM_KEY) => tokens.try_fold(&frame.item, member).map(Cow::Borrowed),
            Some(_) => self.written(pointer),
            None => {
                let mut root = match self.written(pointer) {
                    Some(written) if written.is_object() => written.into_owned(),
                    _ => json!({}),
                };
                root[ITEM_KEY] = frame.item.clone();
                Some(Cow::Owned(root))
            }
        }
    }

    fn written(&self, pointer: &Pointer) -> Option<Cow<'v, Value>> {
        let innermost_first: Vec<&'v Value> = self
            .frames
            .iter()
            .rev()
            .map(|frame| &frame.written)
            .chain([self.state])
            .collect();
        let showing = pointer
            .tokens()
            .fold(showing_through(innermost_first), |layers, token| {
                showing_through(
                    layers
                        .into_iter()
                        .filter_map(|layer| member(layer, token))
                        .collect(),
                )
            });
        match showing.as_slice() {
            [] => None,
            [only] => Some(Cow::Borrowed(only)),
            several => Some(Cow::Owned(merged(several))),
        }
    }
}

fn showing_through(mut innermost_first: Vec<&Value>) -> Vec<&Value> {
    let merging = innermost_first
        .iter()
        .take_while(|layer| layer.is_object())
        .count();
    innermost_first.truncate(merging.max(1));
    innermost_first
}

fn merged(innermost_first: &[&Value]) -> Value {
    let keys: BTreeSet<&String> = innermost_first
        .iter()
        .filter_map(|layer| layer.as_object())
        .flat_map(Map::keys)
        .collect();
    let members = keys.into_iter().map(|key| {
        let showing = showing_through(
            innermost_first
                .iter()
                .filter_map(|layer| layer.get(key))
                .collect(),
        );
        let value = match showing.as_slice() {
            [only] => (*only).clone(),
            several => merged(several),
        };
        (key.clone(), value)
    });
    Value::Object(members.collect())
}

impl Scheduler<'_, '_> {
    fn sequence(
        &mut self,
        steps: &[StepDef],
        sequence: &mut Sequence,
        mut delivery: Option<Delivery>,
    ) -> Option<Outcome> {
        while let Some(definition) = steps.get(sequence.next) {
            match self.advance(definition, &mut sequence.current, delivery.take())? {
                Ok(yielded) => {
                    *sequence.current = None;
                    sequence.last = yielded;
                    sequence.next += 1;
                }
                Err(failure) => return Some(Err(failure)),
            }
        }
        Some(Ok(sequence.last.take()))
    }

    fn advance(
        &mut self,
        definition: &StepDef,
        node: &mut Option<Node>,
        delivery: Option<Delivery>,
    ) -> Option<Outcome> {
        match definition {
            StepDef::Agent { id, output, .. } | StepDef::Tool { id, output, .. } => {
                if node.is_some() {
                    let landing = delivery?;
                    *node = None;
                    return Some(self.land(id, output, landing.result));
                }
                if self.free == 0 {
                    return None;
                }
                match self.admit(definition, id) {
                    Ok(flight) => {
                        self.free -= 1;
                        self.live.admitted.push(flight);
                        *node = Some(Node::Flying);
                        None
                    }
                    Err(code) => Some(Err(Failure {
                        code: code.to_owned(),
                        step: id.clone(),
                    })),
                }
            }
            StepDef::Branch { id, cases, default } => {
                if node.is_none() {
                    if self.free == 0 {
                        return None;
                    }
                    let case = cases.iter().position(|case| self.passes(case));
                    self.step.entry(Entry::BranchTaken { step: id, case });
                    *node = Some(Node::Branch {
                        case,
                        steps: Sequence::default(),
                    });
                }
                let Some(Node::Branch { case, steps }) = node else {
                    panic!("a branch step runs as a branch node");
                };
                let taken = match case {
                    Some(index) => &cases[*index].steps,
                    None => default,
                };
                self.sequence(taken, steps, delivery)
            }
            StepDef::Parallel { id, steps, output } => {
                if node.is_none() {
                    if self.free == 0 {
                        return None;
                    }
                    *node = Some(Fan::of_steps(steps.len()));
                }
                let recorded = self.fan(node, Branches::Steps(steps), delivery)?;
                Some(recorded.and_then(|()| self.fan_in(node, id, output)))
            }
            StepDef::ForEach {
                id,
                items,
                step,
                output,
            } => {
                if node.is_none() {
                    if self.free == 0 {
                        return None;
                    }
                    match self.items_at(items) {
                        Ok(items) => *node = Some(Fan::of_items(items)),
                        Err(code) => {
                            return Some(Err(Failure {
                                code: code.to_owned(),
                                step: id.clone(),
                            }));
                        }
                    }
                }
                let recorded = self.fan(node, Branches::Items(step), delivery)?;
                Some(recorded.and_then(|()| self.fan_in(node, id, output)))
            }
        }
    }

    fn fan(
        &mut self,
        node: &mut Option<Node>,
        branches: Branches,
        mut delivery: Option<Delivery>,
    ) -> Option<Result<(), Failure>> {
        let Some(Node::Fan(fan)) = node else {
            panic!("a fan-out step runs as a fan node");
        };
        let open: Vec<usize> = fan.open.keys().copied().collect();
        for index in open {
            let addressed = delivery
                .as_ref()
                .is_some_and(|delivery| delivery.fans.first() == Some(&index));
            if !addressed && self.free == 0 {
                continue;
            }
            let landing = delivery.take_if(|_| addressed).map(Delivery::past_fan);
            let mut branch = fan.open.remove(&index);
            match self.branch(branches, index, &mut branch, landing) {
                Some(outcome) => {
                    if let Err(failure) = self.record(fan, index, outcome) {
                        return Some(Err(failure));
                    }
                }
                None => {
                    let unfinished = branch.expect("an unfinished step keeps its node");
                    fan.open.insert(index, unfinished);
                }
            }
        }
        while self.free > 0 && fan.next < fan.results.len() {
            let index = fan.next;
            fan.next += 1;
            let mut branch = fan.unstarted_branch(branches, index);
            match self.branch(branches, index, &mut branch, None) {
                Some(outcome) => {
                    if let Err(failure) = self.record(fan, index, outcome) {
                        return Some(Err(failure));
                    }
                }
                None => {
                    let started = branch.expect("a step offered a free slot starts or finishes");
                    fan.open.insert(index, started);
                }
            }
        }
        let all_recorded = fan.open.is_empty() && fan.next == fan.results.len();
        all_recorded.then_some(Ok(()))
    }

    fn branch(
        &mut self,
        branches: Branches,
        index: usize,
        node: &mut Option<Node>,
        delivery: Option<Delivery>,
    ) -> Option<Yield> {
        self.fans.push(index);
        let finished = match branches {
            Branches::Steps(steps) => {
                let outcome = self.advance(&steps[index], node, delivery);
                outcome.map(|outcome| self.yielded(outcome))
            }
            Branches::Items(step) => self.item(step, index, node, delivery),
        };
        self.fans.pop();
        finished
    }

    fn item(
        &mut self,
        definition: &StepDef,
        index: usize,
        node: &mut Option<Node>,
        delivery: Option<Delivery>,
    ) -> Option<Yield> {
        let Some(Node::Item { frame, mut step }) = node.take() else {
            panic!("a for_each item runs as an item node");
        };
        self.items.push(index);
        self.frames.push(frame);
        let outcome = self.advance(definition, &mut step, delivery);
        let finished = outcome.map(|outcome| self.yielded(outcome));
        let frame = self
            .frames
            .pop()
            .expect("the item's frame is the innermost one");
        self.items.pop();
        if finished.is_none() {
            *node = Some(Node::Item { frame, step });
        }
        finished
    }

    fn yielded(&self, outcome: Outcome) -> Yield {
        let written = outcome?.and_then(|pointer| self.view().written(&pointer));
        Ok(written.map_or(Value::Null, Cow::into_owned))
    }

    fn view(&self) -> View<'_> {
        View {
            state: &self.live.state,
            frames: &self.frames,
        }
    }

    fn record(&mut self, fan: &mut Fan, index: usize, finished: Yield) -> Result<(), Failure> {
        let collects = self.plan.definition.on_failure == OnFailure::Collect;
        fan.results[index] = match finished {
            Ok(value) if collects => json!({"ok": value}),
            Ok(value) => value,
            Err(failure) if collects => json!({"error": {"code": failure.code}}),
            Err(failure) => return Err(failure),
        };
        Ok(())
    }

    fn fan_in(&mut self, node: &mut Option<Node>, id: &str, output: &Pointer) -> Outcome {
        let Some(Node::Fan(fan)) = node.take() else {
            panic!("a fan-out step runs as a fan node");
        };
        let array = Value::Array(fan.results);
        let landed = Landed {
            bytes: canonical_bytes(&array),
            value: array,
        };
        self.land(id, output, Ok(landed))
    }

    fn land(&mut self, id: &str, output: &Pointer, result: Result<Landed, String>) -> Outcome {
        let failed = |code: &str| Failure {
            code: code.to_owned(),
            step: id.to_owned(),
        };
        let landed = result.map_err(|code| failed(&code))?;
        if landed.bytes > MAX_OUTPUT_BYTES {
            return Err(failed(STEP_OUTPUT_TOO_LARGE));
        }
        let live = &mut *self.live;
        let written = match self.frames.split_last_mut() {
            None => write(
                &mut live.state,
                &mut live.state_bytes,
                output,
                landed,
                MAX_STATE_BYTES,
            ),
            Some((frame, enclosing)) => {
                let rest_of_view = enclosing
                    .iter()
                    .map(|outer| outer.written_bytes)
                    .sum::<usize>()
                    + live.state_bytes
                    + frame.item_bytes;
                write(
                    &mut frame.written,
                    &mut frame.written_bytes,
                    output,
                    landed,
                    MAX_STATE_BYTES.saturating_sub(rest_of_view),
                )
            }
        };
        written.map_err(failed)?;
        Ok(Some(output.clone()))
    }

    fn admit(&mut self, definition: &StepDef, id: &str) -> Result<Flight, &'static str> {
        let view = View {
            state: &self.live.state,
            frames: &self.frames,
        };
        let work = match definition {
            StepDef::Tool { tool, input, .. } => {
                let known = &self.plan.tools[tool.as_str()];
                let found = view.read(input);
                let arguments = found.as_deref().unwrap_or(&Value::Null);
                let granted = self.plan.definition.permissions.as_deref();
                match tool_verdict(granted, &known.spec, Some(&known.check), arguments) {
                    Verdict::Reject(_) => return Err(INVALID_ARGUMENTS),
                    Verdict::Deny { rule } => {
                        let call_id = step_path(id, &self.items);
                        self.step.entry(Entry::ToolDenied {
                            call_id: &call_id,
                            tool,
                            rule,
                        });
                        return Err(TOOL_DENIED);
                    }
                    Verdict::Run { requires_approval } => Work::Tool {
                        tool: tool.clone(),
                        arguments: canonical::encode(arguments),
                        awaits: if requires_approval {
                            ToolEffect::ApprovalRequest
                        } else {
                            ToolEffect::ToolCall
                        },
                    },
                }
            }
            StepDef::Agent { agent, input, .. } => {
                let input = match view.read(input).as_deref() {
                    Some(Value::String(text)) => text.clone(),
                    Some(value) => canonical::encode(value).into(),
                    None => String::new(),
                };
                if input.trim().is_empty() {
                    return Err(INVALID_ARGUMENTS);
                }
                Work::Agent {
                    agent: agent.clone(),
                    input,
                    suspended: false,
                }
            }
            StepDef::Branch { .. } | StepDef::Parallel { .. } | StepDef::ForEach { .. } => {
                panic!("only agent and tool steps take a concurrency slot")
            }
        };
        Ok(self.flight(id, work))
    }

    fn flight(&self, id: &str, work: Work) -> Flight {
        Flight {
            fans: self.fans.clone(),
            items: self.items.clone(),
            step: id.to_owned(),
            work,
        }
    }

    fn passes(&self, case: &Case) -> bool {
        self.view()
            .read(&case.at)
            .is_some_and(|value| check_args(&case.when, &value).is_ok())
    }

    fn items_at(&self, items: &Pointer) -> Result<Vec<Value>, &'static str> {
        match self.view().read(items).as_deref() {
            Some(Value::Array(items)) if items.len() <= MAX_FOR_EACH_ITEMS => Ok(items.clone()),
            Some(Value::Array(_)) => Err(FOR_EACH_TOO_MANY_ITEMS),
            _ => Err(FOR_EACH_ITEMS_NOT_ARRAY),
        }
    }
}

#[derive(Clone, Copy)]
enum Branches<'d> {
    Steps(&'d [StepDef]),
    Items(&'d StepDef),
}

fn step_path(step: &str, items: &[usize]) -> String {
    items
        .iter()
        .fold(step.to_owned(), |path, index| format!("{path}[{index}]"))
}

impl<'f> Delivery<'f> {
    fn past_fan(self) -> Delivery<'f> {
        Delivery {
            fans: &self.fans[1..],
            result: self.result,
        }
    }
}

fn canonical_bytes(value: &Value) -> usize {
    canonical::encode(value).as_str().len()
}

fn lookup<'v>(state: &'v Value, pointer: &Pointer) -> Option<&'v Value> {
    pointer.tokens().try_fold(state, member)
}

fn member<'v>(value: &'v Value, token: &str) -> Option<&'v Value> {
    match value {
        Value::Object(members) => members.get(token),
        Value::Array(items) => existing_index(token).and_then(|index| items.get(index)),
        _ => None,
    }
}

fn member_mut<'v>(value: &'v mut Value, token: &str) -> Option<&'v mut Value> {
    match value {
        Value::Object(members) => members.get_mut(token),
        Value::Array(items) => existing_index(token).and_then(|index| items.get_mut(index)),
        _ => None,
    }
}

fn existing_index(token: &str) -> Option<usize> {
    array_index(token).ok().flatten()
}

fn write(
    state: &mut Value,
    bytes: &mut usize,
    pointer: &Pointer,
    landed: Landed,
    cap_bytes: usize,
) -> Result<(), &'static str> {
    const KEY_SEPARATOR_BYTES: usize = 1;
    const MEMBER_SEPARATOR_BYTES: usize = 1;
    let state_bytes = *bytes;
    let tokens: Vec<&str> = pointer.tokens().collect();
    let reached = tokens
        .iter()
        .scan(Some(&*state), |at, token| {
            *at = at.and_then(|value| member(value, token));
            *at
        })
        .count();
    let (existing, missing) = tokens.split_at(reached);
    let slot = existing.iter().fold(&*state, |value, token| {
        member(value, token).expect("the leading tokens resolve")
    });
    if !missing.is_empty() && slot.is_array() {
        return Err(STEP_OUTPUT_LEAVES_ARRAY);
    }
    let key_bytes = |key: &str| canonical::string(key).as_str().len() + KEY_SEPARATOR_BYTES;
    let grown = match missing.split_first() {
        None => state_bytes - canonical_bytes(slot) + landed.bytes,
        Some((key, deeper)) => {
            let wrapped: usize = deeper
                .iter()
                .map(|key| key_bytes(key) + OBJECT_BRACES_BYTES)
                .sum();
            let member_bytes = key_bytes(key) + wrapped + landed.bytes;
            match slot {
                Value::Object(members) if members.is_empty() => state_bytes + member_bytes,
                Value::Object(_) => state_bytes + member_bytes + MEMBER_SEPARATOR_BYTES,
                replaced => {
                    state_bytes - canonical_bytes(replaced) + member_bytes + OBJECT_BRACES_BYTES
                }
            }
        }
    };
    if grown > cap_bytes {
        return Err(STEP_OUTPUT_TOO_LARGE);
    }
    *bytes = grown;
    let slot = existing.iter().fold(state, |value, token| {
        member_mut(value, token).expect("the leading tokens resolve")
    });
    let holding = |key: &str, held: Value| Value::Object(Map::from_iter([(key.to_owned(), held)]));
    match missing.split_first() {
        None => *slot = landed.value,
        Some((key, deeper)) => {
            let nested = deeper
                .iter()
                .rev()
                .fold(landed.value, |held, key| holding(key, held));
            match slot {
                Value::Object(members) => {
                    members.insert((*key).to_owned(), nested);
                }
                replaced => *replaced = holding(key, nested),
            }
        }
    }
    Ok(())
}
