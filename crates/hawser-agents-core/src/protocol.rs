use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::agent_file::Format;
use crate::canonical::{self, Canonical};
use crate::codec::{Class, Failure, Provider, SUCCESS_STATUSES, Stop, Usage};
use crate::mcp;
use crate::memory::{self, MemoryRef};
use crate::permissions::{Permissions, check_deny_targets, parse_permissions};
use crate::redact::Pointer;
use crate::runtime::{Budgets, Runtime, check_payload_depth, parse_runtime};
use crate::schema::check_schema;
use crate::tree::{self, Lineage, MAX_CHILDREN_KEY, MAX_HOPS_KEY, TreeCaps};
use crate::workflow::{WorkflowDef, parse_workflow};
use serde_json::{Map, Value, json};

pub const JOURNAL_V0: u64 = 0;
pub const JOURNAL_V1: u64 = 1;
pub const JOURNAL_V2: u64 = 2;
pub const JOURNAL_VERSIONS: [u64; 3] = [JOURNAL_V0, JOURNAL_V1, JOURNAL_V2];
const REQUIRES_V1: &str = r#"requires "v":1"#;
const REQUIRES_V2: &str = r#"requires "v":2"#;

#[derive(Debug, PartialEq, Eq)]
pub enum Input {
    Start(Box<Start>),
    Resume(Resume),
    ModelResult(ModelResult),
    ToolResult(ToolResult),
    Approval(Approval),
    ModelReply(ModelReply),
    ModelHttp(ModelHttp),
    ModelStream(ModelStream),
    ModelStreamEnd(ModelStreamEnd),
    ModelFailure(ModelFailure),
    Continue,
    Close(Close),
    RedactionFailed(RedactionFailed),
    ChildResult(ChildResult),
    ChildCreated(ChildCreated),
    ToolInterrupted(u64),
}

#[derive(Debug, PartialEq, Eq)]
pub struct ChildCreated {
    pub effect: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeedTurn {
    User(String),
    Assistant(String),
}

impl SeedTurn {
    fn text(&self) -> &str {
        match self {
            Self::User(text) | Self::Assistant(text) => text,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Start {
    pub version: u64,
    pub run_id: String,
    pub tenant: Option<String>,
    pub body: StartBody,
    pub agents: BTreeMap<String, Agent>,
    pub agents_json: Option<Canonical>,
    pub agent_budgets: BTreeMap<String, Budgets>,
    pub memory_namespace: Option<String>,
    pub session: Session,
}

#[derive(Debug, PartialEq, Eq)]
pub enum StartBody {
    Agent(Box<AgentStart>),
    Workflow(Box<WorkflowStart>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct AgentStart {
    pub agent: Agent,
    pub agent_json: Canonical,
    pub lineage: Option<Lineage>,
    pub input: String,
    pub seed: Option<Vec<SeedTurn>>,
    pub runtime: Option<Box<Runtime>>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct WorkflowStart {
    pub definition: WorkflowDef,
    pub definition_json: Canonical,
    pub tools: Vec<ToolSpec>,
    pub tools_json: Canonical,
    pub mcp_servers: Vec<String>,
    pub input: Canonical,
}

impl Start {
    fn is_a_child(&self) -> bool {
        match &self.body {
            StartBody::Agent(body) => body.lineage.is_some(),
            StartBody::Workflow(_) => false,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Resume {
    pub version: u64,
    pub journal: Vec<String>,
    pub session: Session,
}

#[derive(Default, PartialEq, Eq)]
pub struct Session {
    pub secrets: Vec<(String, String)>,
    pub stream: bool,
    pub capture_content: bool,
}

impl fmt::Debug for Session {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.secrets.iter().map(|(name, _)| name.as_str()).collect();
        formatter
            .debug_struct("Session")
            .field("secrets", &names)
            .field("stream", &self.stream)
            .field("capture_content", &self.capture_content)
            .finish()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Close {
    pub actor: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RedactionFailed {
    pub effect: u64,
    pub pointer: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Agent {
    pub name: String,
    pub model: String,
    pub instructions: String,
    pub tools: Vec<ToolSpec>,
    pub mcp_servers: Vec<String>,
    pub permissions: Option<Box<Permissions>>,
    pub as_tools: Vec<AsTool>,
    pub handoffs: Vec<String>,
    pub memory: Option<MemoryRef>,
    pub caps: TreeCaps,
}

#[derive(Debug, PartialEq, Eq)]
pub struct AsTool {
    pub agent: String,
    pub name: String,
    pub description: String,
    pub parameters: Canonical,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: Canonical,
    pub requires_approval: bool,
    pub at_most_once: bool,
    pub route: Route,
    pub redact: Vec<Pointer>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Route {
    Host,
    Mcp(McpTool),
    Child { agent: String, mode: Mode },
    Memory { op: MemoryOp },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Tool,
    Handoff,
    Step,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryOp {
    Write,
    Search,
}

impl AsTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.clone(),
            description: self.description.clone(),
            parameters: self.parameters.clone(),
            requires_approval: false,
            at_most_once: false,
            route: Route::Child {
                agent: self.agent.clone(),
                mode: Mode::Tool,
            },
            redact: Vec::new(),
        }
    }
}

fn handoff_spec(target: &str) -> ToolSpec {
    ToolSpec {
        name: format!("{HANDOFF_TOOL_PREFIX}{target}"),
        description: format!("Hand the conversation to {target}"),
        parameters: canonical::encode(&json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false,
        })),
        requires_approval: false,
        at_most_once: false,
        route: Route::Child {
            agent: target.to_owned(),
            mode: Mode::Handoff,
        },
        redact: Vec::new(),
    }
}

impl Mode {
    pub fn wire_name(self) -> &'static str {
        match self {
            Mode::Tool => "tool",
            Mode::Handoff => "handoff",
            Mode::Step => "step",
        }
    }
}

impl MemoryOp {
    pub fn wire_name(self) -> &'static str {
        match self {
            MemoryOp::Write => "write",
            MemoryOp::Search => "search",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct McpTool {
    pub server: String,
    pub tool: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelResult {
    pub effect: u64,
    pub content_json: Canonical,
    pub parts: Vec<Part>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Part {
    Text {
        text: String,
    },
    ToolCall {
        id: String,
        name: String,
        arguments: Canonical,
    },
    Opaque {
        provider: Provider,
        value: Canonical,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelReply {
    pub result: ModelResult,
    pub stop: Option<Stop>,
    pub usage: Option<Usage>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelHttp {
    pub effect: u64,
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: String,
    pub now_ms: u64,
    pub random: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelStream {
    pub effect: u64,
    pub events: Vec<StreamEvent>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct StreamEvent {
    pub event: String,
    pub data: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelStreamEnd {
    pub effect: u64,
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub now_ms: u64,
    pub random: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelFailure {
    pub effect: u64,
    pub failure: Failure,
    pub random: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ToolResult {
    pub effect: u64,
    pub outcome: ToolOutcome,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ToolOutcome {
    Output(Canonical),
    Error { message: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildStatus {
    Running,
    Completed,
    Stopped,
    Suspended,
    Refused,
}

impl ChildStatus {
    pub fn wire_name(self) -> &'static str {
        match self {
            ChildStatus::Running => "running",
            ChildStatus::Completed => "completed",
            ChildStatus::Stopped => "stopped",
            ChildStatus::Suspended => "suspended",
            ChildStatus::Refused => "refused",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingApproval {
    pub run_id: String,
    pub call_id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ChildResult {
    pub effect: u64,
    pub outcome: ChildOutcome,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ChildOutcome {
    Completed {
        output: String,
        spent: Spent,
        handed_off_to: Vec<String>,
    },
    Stopped {
        code: String,
        spent: Spent,
        handed_off_to: Vec<String>,
    },
    Refused {
        code: String,
    },
    Suspended {
        approvals: Vec<PendingApproval>,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Spent {
    pub model_calls: u64,
    pub steps: u64,
    pub tokens: u64,
}

impl ChildOutcome {
    pub fn status(&self) -> ChildStatus {
        match self {
            ChildOutcome::Completed { .. } => ChildStatus::Completed,
            ChildOutcome::Stopped { .. } => ChildStatus::Stopped,
            ChildOutcome::Refused { .. } => ChildStatus::Refused,
            ChildOutcome::Suspended { .. } => ChildStatus::Suspended,
        }
    }

    pub fn code(&self) -> Option<&str> {
        match self {
            ChildOutcome::Stopped { code, .. } | ChildOutcome::Refused { code } => Some(code),
            ChildOutcome::Completed { .. } | ChildOutcome::Suspended { .. } => None,
        }
    }

    pub fn spent(&self) -> Option<&Spent> {
        match self {
            ChildOutcome::Completed { spent, .. } | ChildOutcome::Stopped { spent, .. } => {
                Some(spent)
            }
            ChildOutcome::Refused { .. } | ChildOutcome::Suspended { .. } => None,
        }
    }

    pub fn handed_off_to(&self) -> &[String] {
        match self {
            ChildOutcome::Completed { handed_off_to, .. }
            | ChildOutcome::Stopped { handed_off_to, .. } => handed_off_to,
            ChildOutcome::Refused { .. } | ChildOutcome::Suspended { .. } => &[],
        }
    }
}

impl Spent {
    pub fn to_json(&self) -> Canonical {
        canonical::encode(&json!({
            "model_calls": self.model_calls,
            "steps": self.steps,
            "tokens": self.tokens,
        }))
    }
}

pub(crate) fn approvals_json(approvals: &[PendingApproval]) -> Canonical {
    let approvals: Vec<Canonical> = approvals
        .iter()
        .map(|approval| {
            canonical::object(&[
                ("call_id", canonical::string(&approval.call_id).as_str()),
                ("run_id", canonical::string(&approval.run_id).as_str()),
            ])
        })
        .collect();
    canonical::array_of(&approvals)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Approval {
    pub effect: u64,
    pub approved: bool,
    pub reason: Option<String>,
    pub actor: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Call {
    CheckTenant,
    McpTools {
        server: String,
        tools: Vec<Value>,
    },
    McpHeaders {
        tool: String,
        parameters: Value,
        arguments: Value,
    },
    LoadAgentFile {
        format: Format,
        text: String,
        tools: Vec<String>,
        mcp_servers: Vec<String>,
        memories: Vec<String>,
    },
    MemoryItems,
    MemoryQuery,
    CheckNamespace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    InvalidJson,
    InvalidInput,
    UnexpectedInput,
    InvalidJournal,
    NonDeterminism,
    JournalIncompatible,
    AgentCycle,
    InvalidWorkflow,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CoreError {
    pub kind: ErrorKind,
    pub message: String,
    pub seq: Option<u64>,
}

impl ErrorKind {
    pub fn wire_name(self) -> &'static str {
        match self {
            ErrorKind::InvalidJson => "invalid_json",
            ErrorKind::InvalidInput => "invalid_input",
            ErrorKind::UnexpectedInput => "unexpected_input",
            ErrorKind::InvalidJournal => "invalid_journal",
            ErrorKind::NonDeterminism => "non_determinism",
            ErrorKind::JournalIncompatible => "journal_incompatible",
            ErrorKind::AgentCycle => "agent_cycle",
            ErrorKind::InvalidWorkflow => "invalid_workflow",
        }
    }
}

impl CoreError {
    pub fn to_doc(&self) -> String {
        let kind = canonical::string(self.kind.wire_name());
        let message = canonical::string(&self.message);
        let seq = self.seq.map(|seq| seq.to_string());
        let mut members = vec![("kind", kind.as_str()), ("message", message.as_str())];
        if let Some(seq) = &seq {
            members.push(("seq", seq));
        }
        let error = canonical::object(&members);
        canonical::object(&[("error", error.as_str())]).into()
    }
}

pub fn parse_input(input: &[u8]) -> Result<Input, CoreError> {
    let document = parse_document(input)?;
    let root = Path::Root;
    let fields = Fields::of(&document, &root)?;
    match fields.string("type")? {
        "start" => parse_start(&fields)
            .and_then(reject_reserved_run_id)
            .map(|start| Input::Start(Box::new(start))),
        "resume" => parse_resume(&fields).map(Input::Resume),
        "model_result" => parse_model_result(&fields),
        "model_stream" => parse_model_stream(&fields).map(Input::ModelStream),
        "tool_result" => parse_tool_result(&fields).map(Input::ToolResult),
        "tool_interrupted" => parse_tool_interrupted(&fields).map(Input::ToolInterrupted),
        "approval" => parse_approval(&fields).map(Input::Approval),
        "child_result" => parse_child_result(&fields).map(Input::ChildResult),
        "child_created" => parse_child_created(&fields).map(Input::ChildCreated),
        "continue" => fields.reject_unknown(&["type"]).map(|()| Input::Continue),
        "close" => parse_close(&fields).map(Input::Close),
        _ => Err(invalid_input(&root.key("type"), "unknown input type")),
    }
}

pub fn parse_call(input: &[u8]) -> Result<Call, CoreError> {
    let document = parse_document(input)?;
    let root = Path::Root;
    let fields = Fields::of(&document, &root)?;
    match fields.string("type")? {
        "check_tenant" => {
            fields.reject_unknown(&["tenant", "type"])?;
            fields.token("tenant", &TENANT_TOKEN)?;
            Ok(Call::CheckTenant)
        }
        "mcp_tools" => {
            fields.reject_unknown(&["server", "tools", "type"])?;
            Ok(Call::McpTools {
                server: fields.token("server", &MCP_SERVER_NAME_TOKEN)?.to_owned(),
                tools: fields.array("tools")?.to_vec(),
            })
        }
        "mcp_headers" => {
            fields.reject_unknown(&["arguments", "parameters", "tool", "type"])?;
            Ok(Call::McpHeaders {
                tool: fields.string("tool")?.to_owned(),
                parameters: fields.required("parameters")?.clone(),
                arguments: fields.required("arguments")?.clone(),
            })
        }
        "load_agent_file" => {
            fields.reject_unknown(&[
                "format",
                "mcp_servers",
                "memories",
                "text",
                "tools",
                "type",
            ])?;
            let format = Format::from_wire_name(fields.string("format")?)
                .ok_or_else(|| invalid_input(&root.key("format"), "must be json or yaml"))?;
            let memories = match fields.optional("memories") {
                Some(_) => string_array(&fields, "memories")?,
                None => Vec::new(),
            };
            Ok(Call::LoadAgentFile {
                format,
                text: fields.string("text")?.to_owned(),
                tools: string_array(&fields, "tools")?,
                mcp_servers: string_array(&fields, "mcp_servers")?,
                memories,
            })
        }
        "memory_items" => {
            fields.reject_unknown(&["items", "type"])?;
            memory::check_items(fields.required("items")?, &root.key("items"))?;
            Ok(Call::MemoryItems)
        }
        "memory_query" => {
            fields.reject_unknown(&["filter", "k", "query", "type"])?;
            memory::check_query(&document, &root)?;
            Ok(Call::MemoryQuery)
        }
        "check_namespace" => {
            fields.reject_unknown(&["namespace", "type"])?;
            fields.token("namespace", &memory::NAMESPACE_TOKEN)?;
            Ok(Call::CheckNamespace)
        }
        _ => Err(invalid_input(&root.key("type"), "unknown call type")),
    }
}

fn string_array(fields: &Fields, key: &'static str) -> Result<Vec<String>, CoreError> {
    let path = fields.path.key(key);
    fields
        .array(key)?
        .iter()
        .enumerate()
        .map(|(index, item)| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid_input(&path.index(index), "must be a string"))
        })
        .collect()
}

pub(crate) fn require_v1(version: u64, path: &Path) -> Result<(), CoreError> {
    if version >= JOURNAL_V1 {
        Ok(())
    } else {
        Err(invalid_input(path, REQUIRES_V1))
    }
}

pub(crate) fn require_v2(version: u64, path: &Path) -> Result<(), CoreError> {
    if version >= JOURNAL_V2 {
        Ok(())
    } else {
        Err(invalid_input(path, REQUIRES_V2))
    }
}

pub(crate) fn parse_version(fields: &Fields) -> Result<u64, CoreError> {
    let version = fields.optional_u64("v")?.unwrap_or(JOURNAL_V0);
    if JOURNAL_VERSIONS.contains(&version) {
        Ok(version)
    } else {
        Err(invalid_input(&fields.path.key("v"), "unsupported version"))
    }
}

pub(crate) fn parse_close(fields: &Fields) -> Result<Close, CoreError> {
    fields.reject_unknown(&["actor", "type"])?;
    Ok(Close {
        actor: parse_actor(fields)?,
    })
}

pub(crate) fn parse_redaction_failed(fields: &Fields) -> Result<RedactionFailed, CoreError> {
    fields.reject_unknown(&["call_id", "effect", "pointer"])?;
    fields.string("call_id")?;
    Ok(RedactionFailed {
        effect: fields.u64("effect")?,
        pointer: fields.string("pointer")?.to_owned(),
    })
}

fn parse_actor(fields: &Fields) -> Result<Option<String>, CoreError> {
    fields
        .optional("actor")
        .map(|_| {
            let actor = fields.string("actor")?;
            check_actor(actor, &fields.path.key("actor"))?;
            Ok(actor.to_owned())
        })
        .transpose()
}

pub(crate) fn check_actor(actor: &str, path: &Path) -> Result<(), CoreError> {
    if is_actor(actor) {
        Ok(())
    } else {
        Err(invalid_input(
            path,
            &format!("must be 1 to {ACTOR_MAX_CHARS} characters without control characters"),
        ))
    }
}

fn parse_session(value: &Value, path: &Path) -> Result<Session, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["capture_content", "secrets", "stream"])?;
    let secrets = fields
        .optional("secrets")
        .map(|secrets| parse_secrets(secrets, &path.key("secrets")))
        .transpose()?
        .unwrap_or_default();
    Ok(Session {
        secrets,
        stream: fields.optional_bool("stream")?.unwrap_or(false),
        capture_content: fields.optional_bool("capture_content")?.unwrap_or(false),
    })
}

enum SecretName {
    Token(&'static TokenRule),
    Provider,
}

impl SecretName {
    fn accepts(&self, name: &str) -> bool {
        match self {
            SecretName::Token(token) => token.accepts(name),
            SecretName::Provider => is_provider(name),
        }
    }

    fn rule(&self) -> String {
        match self {
            SecretName::Token(token) => token.rule(),
            SecretName::Provider => "unknown provider".to_owned(),
        }
    }
}

struct SecretGroup {
    key: &'static str,
    name: SecretName,
    placeholder: fn(&str) -> String,
}

const SECRET_GROUPS: [SecretGroup; 3] = [
    SecretGroup {
        key: "user",
        name: SecretName::Token(&USER_SECRET_NAME_TOKEN),
        placeholder: user_secret_placeholder,
    },
    SecretGroup {
        key: "providers",
        name: SecretName::Provider,
        placeholder: provider_secret_placeholder,
    },
    SecretGroup {
        key: "mcp",
        name: SecretName::Token(&MCP_SERVER_NAME_TOKEN),
        placeholder: mcp_secret_placeholder,
    },
];
pub(crate) const SECRET_VALUE_MIN_BYTES: usize = 8;
const SECRET_VALUE_MAX_BYTES: usize = 8 * 1024;
const MAX_SECRET_VALUES: usize = 128;

fn parse_secrets(value: &Value, path: &Path) -> Result<Vec<(String, String)>, CoreError> {
    let fields = Fields::of(value, path)?;
    let group_keys = SECRET_GROUPS.map(|group| group.key);
    fields.reject_unknown(&group_keys)?;
    let mut secrets = Vec::new();
    for group in &SECRET_GROUPS {
        let Some(members) = fields.optional(group.key) else {
            continue;
        };
        let group_path = path.key(group.key);
        let members = members
            .as_object()
            .ok_or_else(|| invalid_input(&group_path, "must be an object"))?;
        for (name, secret) in members {
            let name_path = group_path.key(name);
            if !group.name.accepts(name) {
                return Err(invalid_input(&name_path, &group.name.rule()));
            }
            let secret = secret
                .as_str()
                .filter(|secret| {
                    (SECRET_VALUE_MIN_BYTES..=SECRET_VALUE_MAX_BYTES).contains(&secret.len())
                })
                .ok_or_else(|| {
                    invalid_input(
                        &name_path,
                        &format!(
                            "must be a string of {SECRET_VALUE_MIN_BYTES} to {SECRET_VALUE_MAX_BYTES} bytes"
                        ),
                    )
                })?;
            secrets.push(((group.placeholder)(name), secret.to_owned()));
        }
    }
    if secrets.len() > MAX_SECRET_VALUES {
        return Err(invalid_input(
            path,
            &format!("must hold at most {MAX_SECRET_VALUES} values"),
        ));
    }
    secrets.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    Ok(secrets)
}

fn user_secret_placeholder(name: &str) -> String {
    name.to_owned()
}

fn provider_secret_placeholder(provider: &str) -> String {
    format!("providers.{provider}.api_key")
}

fn mcp_secret_placeholder(server: &str) -> String {
    format!("mcp.{server}.bearer")
}

pub(crate) const PARSED_DEPTH_MAX: usize = 127;

pub(crate) fn parse_document(input: &[u8]) -> Result<Value, CoreError> {
    serde_json::from_slice(input).map_err(|error| CoreError {
        kind: ErrorKind::InvalidJson,
        message: error.to_string(),
        seq: None,
    })
}

fn parse_resume(fields: &Fields) -> Result<Resume, CoreError> {
    fields.reject_unknown(&["journal", "session", "type", "v"])?;
    let version = parse_version(fields)?;
    let session = fields.session(version)?;
    let journal_path = fields.path.key("journal");
    let journal = fields
        .array("journal")?
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            entry
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid_input(&journal_path.index(index), "must be a string"))
        })
        .collect::<Result<_, _>>()?;
    Ok(Resume {
        version,
        journal,
        session,
    })
}

pub(crate) fn parse_start(fields: &Fields) -> Result<Start, CoreError> {
    if fields.optional(WORKFLOW_KEY).is_some() {
        return parse_workflow_start(fields);
    }
    fields.reject_unknown(&[
        "agent",
        "agents",
        "input",
        "lineage",
        "memory_namespace",
        "run_id",
        "seed",
        "session",
        "tenant",
        "type",
        "v",
    ])?;
    let version = parse_version(fields)?;
    let tenant = parse_tenant(fields, version)?;
    let session = fields.session(version)?;
    let agent_value = fields.required("agent")?;
    let agent_path = fields.path.key("agent");
    let run_id = fields.token("run_id", &RUN_ID_TOKEN)?.to_owned();
    let (agent, runtime) = parse_agent(agent_value, &agent_path, version)?;
    if version >= JOURNAL_V1 && runtime.is_none() {
        return Err(invalid_input(&agent_path.key("runtime"), "is required"));
    }
    if let Some(runtime) = &runtime {
        require_v1_providers(runtime, agent_value, &agent_path, version)?;
    }
    let agent_json = agent_json(agent_value, runtime.as_deref());
    let agents_path = fields.path.key("agents");
    let (agents, agents_json, agent_budgets) = match fields.optional_v2(version, "agents")? {
        Some(agents) => {
            let ParsedAgents {
                agents,
                journaled,
                budgets,
            } = parse_agents(agents, &agents_path, version)?;
            check_root_entry(&agent, &agent_json, &journaled, &agents_path)?;
            (
                agents,
                Some(canonical::encode(&Value::Object(journaled))),
                budgets,
            )
        }
        None => (BTreeMap::new(), None, BTreeMap::new()),
    };
    let lineage_path = fields.path.key("lineage");
    let lineage = fields
        .optional_v2(version, "lineage")?
        .map(|lineage| tree::parse_lineage(lineage, &lineage_path))
        .transpose()?;
    let memory_namespace = parse_memory_namespace(fields, version)?;
    if version >= JOURNAL_V2 {
        let depth = lineage.as_ref().map_or(0, |lineage| lineage.depth);
        check_tree(&agent, &agents, depth)?;
    }
    if version >= JOURNAL_V1 && tenant.is_none() {
        return Err(missing_tenant(fields.path, Some(&agent), &agents));
    }
    let input = fields.string("input")?;
    if runtime.is_some() && input.trim().is_empty() {
        return Err(invalid_input(
            &fields.path.key("input"),
            "must not be blank",
        ));
    }
    let seed_path = fields.path.key("seed");
    let seed = fields
        .optional_v2(version, "seed")?
        .map(|seed| parse_seed(seed, &seed_path))
        .transpose()?;
    if let Some(seed) = &seed {
        check_seed_sendable(seed, &seed_path)?;
    }
    Ok(Start {
        version,
        run_id,
        tenant: tenant.map(str::to_owned),
        body: StartBody::Agent(Box::new(AgentStart {
            agent,
            agent_json,
            lineage,
            input: input.to_owned(),
            seed,
            runtime,
        })),
        agents,
        agents_json,
        agent_budgets,
        memory_namespace: memory_namespace.map(str::to_owned),
        session,
    })
}

fn parse_memory_namespace<'a>(
    fields: &Fields<'a>,
    version: u64,
) -> Result<Option<&'a str>, CoreError> {
    fields
        .optional_v2(version, "memory_namespace")?
        .map(|_| fields.token("memory_namespace", &memory::NAMESPACE_TOKEN))
        .transpose()
}

fn parse_workflow_start(fields: &Fields) -> Result<Start, CoreError> {
    fields.reject_unknown(&[
        "agents",
        "input",
        "mcp_servers",
        "memory_namespace",
        "run_id",
        "session",
        "tenant",
        "tools",
        "type",
        "v",
        WORKFLOW_KEY,
    ])?;
    let version = parse_version(fields)?;
    let workflow_path = fields.path.key(WORKFLOW_KEY);
    require_v2(version, &workflow_path)?;
    let tenant = parse_tenant(fields, version)?;
    let session = fields.session(version)?;
    let run_id = fields.token("run_id", &RUN_ID_TOKEN)?.to_owned();
    let agents_path = fields.path.key("agents");
    let (agents, agents_json, agent_budgets) = match fields.optional("agents") {
        Some(agents) => {
            let parsed = parse_agents(agents, &agents_path, version)?;
            (
                parsed.agents,
                Some(canonical::encode(&Value::Object(parsed.journaled))),
                parsed.budgets,
            )
        }
        None => (BTreeMap::new(), None, BTreeMap::new()),
    };
    for (name, entry) in &agents {
        check_references(entry, &agents_path.key(name), &agents)?;
    }
    let mcp_servers = fields
        .optional("mcp_servers")
        .map(|servers| parse_mcp_servers(servers, &fields.path.key("mcp_servers")))
        .transpose()?
        .unwrap_or_default();
    let tools = parse_listed_tools(fields, &mcp_servers, StartRules::Runtime, version)?;
    let tools_path = fields.path.key("tools");
    let tool_names = tools.iter().map(|tool| tool.name.as_str()).enumerate();
    if let Some(index) = first_duplicate(tool_names) {
        let named_by = match tools[index].route {
            Route::Mcp(_) => "mcp",
            Route::Host | Route::Child { .. } | Route::Memory { .. } => "name",
        };
        return Err(invalid_input(
            &tools_path.index(index).key(named_by),
            DUPLICATE_TOOL_NAME,
        ));
    }
    let tool_names: Vec<String> = tools.iter().map(|tool| tool.name.clone()).collect();
    let written = fields.required(WORKFLOW_KEY)?;
    let definition = parse_workflow(written, &workflow_path, &agents, &tool_names)?;
    for agent in definition.step_agents() {
        tree::check_graph(agent, &agents, tree::STEP_CHILD_DEPTH)?;
    }
    let memory_namespace = parse_memory_namespace(fields, version)?;
    let Some(tenant) = tenant else {
        return Err(missing_tenant(fields.path, None, &agents));
    };
    let input = fields.required("input")?;
    check_payload_depth(input, &fields.path.key("input"))?;
    Ok(Start {
        version,
        run_id,
        tenant: Some(tenant.to_owned()),
        body: StartBody::Workflow(Box::new(WorkflowStart {
            definition_json: definition.resolved_json(written),
            definition,
            tools_json: canonical::encode(fields.required("tools")?),
            tools,
            mcp_servers,
            input: canonical::encode(input),
        })),
        agents,
        agents_json,
        agent_budgets,
        memory_namespace: memory_namespace.map(str::to_owned),
        session,
    })
}

fn parse_seed(value: &Value, path: &Path) -> Result<Vec<SeedTurn>, CoreError> {
    let turns = value
        .as_array()
        .ok_or_else(|| invalid_input(path, "must be an array"))?;
    let seed = turns
        .iter()
        .enumerate()
        .map(|(index, turn)| parse_seed_turn(turn, &path.index(index)))
        .collect::<Result<Vec<_>, _>>()?;
    match seed.first() {
        Some(SeedTurn::User(_)) => Ok(seed),
        _ => Err(invalid_input(path, "must start with a user turn")),
    }
}

fn check_seed_sendable(seed: &[SeedTurn], path: &Path) -> Result<(), CoreError> {
    if let Some(blank) = seed.iter().position(|turn| turn.text().trim().is_empty()) {
        return Err(invalid_input(
            &path.index(blank).key(SEED_TEXT),
            "must not be blank",
        ));
    }
    match seed.last() {
        Some(SeedTurn::User(_)) => Ok(()),
        _ => Err(invalid_input(path, "must end with a user turn")),
    }
}

fn parse_seed_turn(value: &Value, path: &Path) -> Result<SeedTurn, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&[SEED_ROLE, SEED_TEXT])?;
    let text = fields.string(SEED_TEXT)?.to_owned();
    match fields.string(SEED_ROLE)? {
        USER_ROLE => Ok(SeedTurn::User(text)),
        ASSISTANT_ROLE => Ok(SeedTurn::Assistant(text)),
        _ => Err(invalid_input(
            &path.key(SEED_ROLE),
            "must be user or assistant",
        )),
    }
}

pub(crate) fn seed_json(seed: &[SeedTurn]) -> Canonical {
    let turns: Vec<Canonical> = seed
        .iter()
        .map(|turn| {
            let (role, text) = match turn {
                SeedTurn::User(text) => (USER_ROLE, text),
                SeedTurn::Assistant(text) => (ASSISTANT_ROLE, text),
            };
            canonical::object(&[
                (SEED_ROLE, canonical::string(role).as_str()),
                (SEED_TEXT, canonical::string(text).as_str()),
            ])
        })
        .collect();
    canonical::array_of(&turns)
}

fn reject_reserved_run_id(start: Start) -> Result<Start, CoreError> {
    if !start.is_a_child() && start.run_id.starts_with(tree::CHILD_RUN_ID_PREFIX) {
        return Err(invalid_input(&Path::Root.key("run_id"), RESERVED_RUN_ID));
    }
    Ok(start)
}

fn parse_tenant<'a>(fields: &Fields<'a>, version: u64) -> Result<Option<&'a str>, CoreError> {
    fields.optional_v1(version, "tenant")?;
    let checked_after_tree = version >= JOURNAL_V2 && fields.optional("tenant").is_none();
    if version < JOURNAL_V1 || checked_after_tree {
        return Ok(None);
    }
    fields.token("tenant", &TENANT_TOKEN).map(Some)
}

fn missing_tenant(
    start: &Path,
    agent: Option<&Agent>,
    agents: &BTreeMap<String, Agent>,
) -> CoreError {
    let tenant = start.key("tenant");
    let agent_path = start.key("agent");
    let agents_path = start.key("agents");
    let memory_at = match agent.and_then(|agent| agent.memory.as_ref()) {
        Some(_) => Some(agent_path.key("memory").to_string()),
        None => agents
            .iter()
            .find(|(_, entry)| entry.memory.is_some())
            .map(|(name, _)| agents_path.key(name).key("memory").to_string()),
    };
    match memory_at {
        Some(memory) => invalid_input(
            &tenant,
            &format!("memory_requires_tenant: {memory} needs a tenant"),
        ),
        None => invalid_input(&tenant, "is required"),
    }
}

struct ParsedAgents {
    agents: BTreeMap<String, Agent>,
    journaled: Map<String, Value>,
    budgets: BTreeMap<String, Budgets>,
}

fn parse_agents(value: &Value, path: &Path, version: u64) -> Result<ParsedAgents, CoreError> {
    let members = value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?;
    let mut agents = BTreeMap::new();
    let mut journaled = Map::new();
    let mut budgets = BTreeMap::new();
    for (key, agent_value) in members {
        let agent_path = path.key(key);
        let (agent, runtime) = parse_agent(agent_value, &agent_path, version)?;
        let runtime =
            runtime.ok_or_else(|| invalid_input(&agent_path.key("runtime"), "is required"))?;
        if agent.name != *key {
            return Err(invalid_input(
                &agent_path.key("name"),
                "must equal its agents key",
            ));
        }
        let mut resolved = agent_value.clone();
        resolved["runtime"] = runtime.to_value();
        journaled.insert(key.clone(), resolved);
        budgets.insert(key.clone(), runtime.budgets);
        agents.insert(key.clone(), agent);
    }
    Ok(ParsedAgents {
        agents,
        journaled,
        budgets,
    })
}

fn check_root_entry(
    agent: &Agent,
    agent_json: &Canonical,
    journaled: &Map<String, Value>,
    agents_path: &Path,
) -> Result<(), CoreError> {
    match journaled.get(&agent.name) {
        Some(entry) if canonical::encode(entry) != *agent_json => Err(invalid_input(
            &agents_path.key(&agent.name),
            "must equal agent",
        )),
        _ => Ok(()),
    }
}

fn check_tree(agent: &Agent, agents: &BTreeMap<String, Agent>, depth: u8) -> Result<(), CoreError> {
    let root = Path::Root;
    let agents_path = root.key("agents");
    check_references(agent, &root.key("agent"), agents)?;
    for (name, entry) in agents {
        check_references(entry, &agents_path.key(name), agents)?;
    }
    if agents.contains_key(&agent.name) {
        return tree::check_graph(&agent.name, agents, depth);
    }
    agent
        .as_tools
        .iter()
        .try_for_each(|as_tool| tree::check_graph(&as_tool.agent, agents, depth + 1))
}

fn check_references(
    agent: &Agent,
    path: &Path,
    agents: &BTreeMap<String, Agent>,
) -> Result<(), CoreError> {
    let as_tools = path.key("as_tools");
    for (index, as_tool) in agent.as_tools.iter().enumerate() {
        if !agents.contains_key(&as_tool.agent) {
            return Err(invalid_input(
                &as_tools.index(index).key("agent"),
                UNKNOWN_AGENT,
            ));
        }
    }
    let handoffs = path.key("handoffs");
    match agent
        .handoffs
        .iter()
        .position(|target| !agents.contains_key(target))
    {
        Some(index) => Err(invalid_input(&handoffs.index(index), UNKNOWN_AGENT)),
        None => Ok(()),
    }
}

fn require_v1_providers(
    runtime: &Runtime,
    agent: &Value,
    agent_path: &Path,
    version: u64,
) -> Result<(), CoreError> {
    let Some(index) = runtime
        .chain
        .iter()
        .position(|entry| entry.provider.requires_v1())
    else {
        return Ok(());
    };
    let runtime_path = agent_path.key("runtime");
    let resolved_form = agent["runtime"].get("chain").is_some();
    match (resolved_form, index) {
        (true, _) => require_v1(
            version,
            &runtime_path.key("chain").index(index).key("provider"),
        ),
        (false, 0) => require_v1(version, &agent_path.key("model")),
        (false, _) => require_v1(version, &runtime_path.key("fallback").index(index - 1)),
    }
}

fn agent_json(agent: &Value, runtime: Option<&Runtime>) -> Canonical {
    let Some(runtime) = runtime else {
        return canonical::encode(agent);
    };
    let mut resolved = agent.clone();
    resolved["runtime"] = runtime.to_value();
    canonical::encode(&resolved)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StartRules {
    V0,
    Runtime,
}

fn parse_agent(
    value: &Value,
    path: &Path,
    version: u64,
) -> Result<(Agent, Option<Box<Runtime>>), CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&[
        "as_tools",
        "handoffs",
        "instructions",
        MAX_CHILDREN_KEY,
        MAX_HOPS_KEY,
        "mcp_servers",
        "memory",
        "model",
        "name",
        "permissions",
        "runtime",
        "tools",
    ])?;
    let mcp_servers = fields
        .optional_v1(version, "mcp_servers")?
        .map(|servers| parse_mcp_servers(servers, &path.key("mcp_servers")))
        .transpose()?
        .unwrap_or_default();
    let runtime = fields.optional("runtime");
    let rules = match runtime {
        Some(_) => StartRules::Runtime,
        None => StartRules::V0,
    };
    let tools_path = path.key("tools");
    let mut tools = parse_listed_tools(&fields, &mcp_servers, rules, version)?;
    let as_tools_path = path.key("as_tools");
    let as_tools = fields
        .optional_v2(version, "as_tools")?
        .map(|as_tools| parse_as_tools(as_tools, &as_tools_path))
        .transpose()?
        .unwrap_or_default();
    let listed_tools = tools.len();
    tools.extend(as_tools.iter().map(AsTool::spec));
    if !as_tools.is_empty() && tools.len() > MAX_TOOLS_V1 {
        return Err(invalid_input(&as_tools_path, &max_declared_tools_rule()));
    }
    let handoffs_path = path.key("handoffs");
    let handoffs = fields
        .optional_v2(version, "handoffs")?
        .map(|handoffs| parse_handoffs(handoffs, &handoffs_path))
        .transpose()?
        .unwrap_or_default();
    let first_handoff = tools.len();
    tools.extend(handoffs.iter().map(|target| handoff_spec(target)));
    if !handoffs.is_empty() && tools.len() > MAX_TOOLS_V1 {
        return Err(invalid_input(&handoffs_path, &max_declared_tools_rule()));
    }
    let memory_path = path.key("memory");
    let memory = fields
        .optional_v2(version, "memory")?
        .map(|memory| memory::parse_memory_ref(memory, &memory_path))
        .transpose()?;
    if memory.is_some() {
        tools.extend(memory::tool_specs());
        if tools.len() > MAX_TOOLS_V1 {
            return Err(invalid_input(
                &memory_path,
                &format!(
                    "adds {} tools past the limit of {MAX_TOOLS_V1} tools",
                    memory::TOOL_COUNT
                ),
            ));
        }
    }
    let tool_names = tools.iter().map(|tool| tool.name.as_str()).enumerate();
    if let Some(index) = first_duplicate(tool_names) {
        return Err(match tools[index].route {
            Route::Child {
                mode: Mode::Handoff,
                ..
            } => invalid_input(
                &handoffs_path.index(index - first_handoff),
                DUPLICATE_TOOL_NAME,
            ),
            Route::Child { .. } => invalid_input(
                &as_tools_path.index(index - listed_tools).key("name"),
                DUPLICATE_TOOL_NAME,
            ),
            Route::Mcp(_) => {
                invalid_input(&tools_path.index(index).key("mcp"), DUPLICATE_TOOL_NAME)
            }
            Route::Memory { .. } => invalid_input(&memory_path, DUPLICATE_TOOL_NAME),
            Route::Host => invalid_input(&tools_path.index(index).key("name"), DUPLICATE_TOOL_NAME),
        });
    }
    let permissions = fields
        .optional_v1(version, "permissions")?
        .map(|permissions| parse_permissions(permissions, &path.key("permissions")))
        .transpose()?
        .map(Box::new);
    if let Some(permissions) = &permissions {
        check_deny_targets(permissions, &tools, &mcp_servers, &path.key("permissions"))?;
    }
    let name = match version {
        JOURNAL_V2.. => fields.token("name", &AGENT_NAME_TOKEN)?,
        _ => fields.non_empty_string("name")?,
    };
    let agent = Agent {
        name: name.to_owned(),
        model: fields.non_empty_string("model")?.to_owned(),
        instructions: fields.string("instructions")?.to_owned(),
        tools,
        mcp_servers,
        permissions,
        as_tools,
        handoffs,
        memory,
        caps: TreeCaps::parse(&fields, version)?,
    };
    let runtime = runtime
        .map(|runtime| {
            parse_runtime(
                runtime,
                &path.key("runtime"),
                &agent.model,
                !agent.tools.is_empty(),
            )
        })
        .transpose()?
        .map(Box::new);
    Ok((agent, runtime))
}

fn parse_listed_tools(
    owner: &Fields,
    mcp_servers: &[String],
    rules: StartRules,
    version: u64,
) -> Result<Vec<ToolSpec>, CoreError> {
    let tools_path = owner.path.key("tools");
    let tool_values = owner.array("tools")?;
    if version >= JOURNAL_V1 && tool_values.len() > MAX_TOOLS_V1 {
        return Err(invalid_input(&tools_path, &max_tools_rule()));
    }
    tool_values
        .iter()
        .enumerate()
        .map(|(index, tool)| {
            let tool_path = tools_path.index(index);
            if tool.get("mcp").is_none() {
                return parse_tool(tool, &tool_path, rules, version);
            }
            require_v1(version, &tool_path.key("mcp"))?;
            parse_mcp_tool(tool, &tool_path, mcp_servers, version)
        })
        .collect()
}

fn parse_tool(
    value: &Value,
    path: &Path,
    rules: StartRules,
    version: u64,
) -> Result<ToolSpec, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&[
        "at_most_once",
        "description",
        "name",
        "parameters",
        "redact",
        "requires_approval",
    ])?;
    let name = fields.token("name", &TOOL_NAME_TOKEN)?.to_owned();
    let parameters = fields.object("parameters")?;
    if rules == StartRules::Runtime {
        let parameters_path = path.key("parameters");
        check_payload_depth(parameters, &parameters_path)?;
        check_schema(parameters, &parameters_path)?;
    }
    Ok(ToolSpec {
        name,
        description: fields.string("description")?.to_owned(),
        parameters: canonical::encode(parameters),
        requires_approval: fields.optional_bool("requires_approval")?.unwrap_or(false),
        at_most_once: parse_at_most_once(&fields, version)?,
        route: Route::Host,
        redact: parse_marks(&fields, version)?,
    })
}

fn parse_at_most_once(tool: &Fields, version: u64) -> Result<bool, CoreError> {
    tool.optional_v1(version, "at_most_once")?;
    Ok(tool.optional_bool("at_most_once")?.unwrap_or(false))
}

fn parse_marks(tool: &Fields, version: u64) -> Result<Vec<Pointer>, CoreError> {
    let Some(marks) = tool.optional_v1(version, "redact")? else {
        return Ok(Vec::new());
    };
    let path = tool.path.key("redact");
    let marks = marks
        .as_array()
        .ok_or_else(|| invalid_input(&path, "must be an array"))?;
    if marks.len() > MAX_MARKS {
        return Err(invalid_input(
            &path,
            &format!("must hold at most {MAX_MARKS} pointers"),
        ));
    }
    marks
        .iter()
        .enumerate()
        .map(|(index, mark)| {
            mark.as_str()
                .and_then(Pointer::parse)
                .ok_or_else(|| invalid_input(&path.index(index), POINTER_RULE))
        })
        .collect()
}

fn parse_mcp_tool(
    value: &Value,
    path: &Path,
    servers: &[String],
    version: u64,
) -> Result<ToolSpec, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&[
        "at_most_once",
        "description",
        "mcp",
        "parameters",
        "redact",
        "requires_approval",
    ])?;
    let mcp_path = path.key("mcp");
    let mcp_fields = Fields::of(fields.required("mcp")?, &mcp_path)?;
    mcp_fields.reject_unknown(&["server", "tool"])?;
    let server = mcp_fields.string("server")?;
    if !servers.iter().any(|known| known == server) {
        return Err(invalid_input(
            &mcp_path.key("server"),
            "must name an agent.mcp_servers entry",
        ));
    }
    let tool = mcp_fields.string("tool")?;
    let tool_path = mcp_path.key("tool");
    mcp::check_tool_name(tool, &tool_path)?;
    let name =
        mcp::exposed_name(server, tool).map_err(|problem| invalid_input(&tool_path, &problem))?;
    let description = fields.string("description")?;
    mcp::check_description(description, &path.key("description"))?;
    let parameters = fields.object("parameters")?;
    mcp::check_parameters(parameters, &path.key("parameters"))?;
    Ok(ToolSpec {
        name,
        description: description.to_owned(),
        parameters: canonical::encode(parameters),
        requires_approval: fields.optional_bool("requires_approval")?.unwrap_or(false),
        at_most_once: parse_at_most_once(&fields, version)?,
        route: Route::Mcp(McpTool {
            server: server.to_owned(),
            tool: tool.to_owned(),
        }),
        redact: parse_marks(&fields, version)?,
    })
}

fn parse_as_tools(value: &Value, path: &Path) -> Result<Vec<AsTool>, CoreError> {
    let as_tools = value
        .as_array()
        .ok_or_else(|| invalid_input(path, "must be an array"))?;
    as_tools
        .iter()
        .enumerate()
        .map(|(index, as_tool)| parse_as_tool(as_tool, &path.index(index)))
        .collect()
}

fn parse_as_tool(value: &Value, path: &Path) -> Result<AsTool, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["agent", "description", "name", "parameters"])?;
    let agent = fields.non_empty_string("agent")?;
    let name = fields.token("name", &TOOL_NAME_TOKEN)?;
    let description = fields.string("description")?;
    let parameters = fields.object("parameters")?;
    let parameters_path = path.key("parameters");
    check_payload_depth(parameters, &parameters_path)?;
    check_schema(parameters, &parameters_path)?;
    Ok(AsTool {
        agent: agent.to_owned(),
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: canonical::encode(parameters),
    })
}

fn parse_handoffs(value: &Value, path: &Path) -> Result<Vec<String>, CoreError> {
    let handoffs = value
        .as_array()
        .ok_or_else(|| invalid_input(path, "must be an array"))?;
    handoffs
        .iter()
        .enumerate()
        .map(|(index, target)| {
            target
                .as_str()
                .filter(|target| !target.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid_input(&path.index(index), "must be a non-empty string"))
        })
        .collect()
}

fn parse_mcp_servers(value: &Value, path: &Path) -> Result<Vec<String>, CoreError> {
    let servers = value
        .as_array()
        .ok_or_else(|| invalid_input(path, "must be an array"))?;
    let mut names: Vec<String> = Vec::with_capacity(servers.len());
    for (index, server) in servers.iter().enumerate() {
        let server_path = path.index(index);
        let name = server
            .as_str()
            .filter(|name| MCP_SERVER_NAME_TOKEN.accepts(name))
            .ok_or_else(|| invalid_input(&server_path, &MCP_SERVER_NAME_TOKEN.rule()))?;
        if names
            .last()
            .is_some_and(|previous| previous.as_str() >= name)
        {
            return Err(invalid_input(&server_path, "must be sorted and unique"));
        }
        names.push(name.to_owned());
    }
    Ok(names)
}

const MODEL_RESULT_KINDS: [&str; 4] = ["response", "http", "stream_end", "failure"];
const HTTP_STATUSES: std::ops::RangeInclusive<u16> = 100..=599;
const MAX_STREAM_EVENTS: usize = 256;
const MAX_STREAM_BATCH_BYTES: usize = 1024 * 1024;

pub(crate) fn parse_model_result(fields: &Fields) -> Result<Input, CoreError> {
    let present: Vec<&str> = MODEL_RESULT_KINDS
        .into_iter()
        .filter(|kind| fields.optional(kind).is_some())
        .collect();
    match present.as_slice() {
        [] | ["response"] => parse_response(fields),
        ["http"] => parse_http(fields).map(Input::ModelHttp),
        ["stream_end"] => parse_stream_end(fields).map(Input::ModelStreamEnd),
        ["failure"] => parse_host_failure(fields).map(Input::ModelFailure),
        _ => Err(invalid_input(
            fields.path,
            "exactly one of response, http, stream_end, failure is required",
        )),
    }
}

fn parse_model_stream(fields: &Fields) -> Result<ModelStream, CoreError> {
    fields.reject_unknown(&["effect", "events", "type"])?;
    let events_path = fields.path.key("events");
    let events = fields.array("events")?;
    if events.len() > MAX_STREAM_EVENTS {
        return Err(invalid_input(
            &events_path,
            &format!("must hold at most {MAX_STREAM_EVENTS} events"),
        ));
    }
    let events = events
        .iter()
        .enumerate()
        .map(|(index, event)| {
            let event_path = events_path.index(index);
            let event = Fields::of(event, &event_path)?;
            event.reject_unknown(&["data", "event"])?;
            Ok(StreamEvent {
                event: event.string("event")?.to_owned(),
                data: event.string("data")?.to_owned(),
            })
        })
        .collect::<Result<Vec<StreamEvent>, CoreError>>()?;
    let batch_bytes: usize = events
        .iter()
        .map(|event| event.event.len() + event.data.len())
        .sum();
    if batch_bytes > MAX_STREAM_BATCH_BYTES {
        return Err(invalid_input(
            &events_path,
            &format!("must hold at most {MAX_STREAM_BATCH_BYTES} bytes"),
        ));
    }
    Ok(ModelStream {
        effect: fields.u64("effect")?,
        events,
    })
}

fn parse_stream_end(fields: &Fields) -> Result<ModelStreamEnd, CoreError> {
    fields.reject_unknown(&["effect", "now_ms", "random", "stream_end", "type"])?;
    let end_path = fields.path.key("stream_end");
    let end = Fields::of(fields.required("stream_end")?, &end_path)?;
    end.reject_unknown(&["headers", "status"])?;
    let status = u16::try_from(end.u64("status")?)
        .ok()
        .filter(|status| SUCCESS_STATUSES.contains(status))
        .ok_or_else(|| {
            invalid_input(
                &end_path.key("status"),
                "must be a 2xx status; send other replies as http",
            )
        })?;
    Ok(ModelStreamEnd {
        effect: fields.u64("effect")?,
        status,
        headers: parse_headers(end.required("headers")?, &end_path.key("headers"))?,
        now_ms: fields.u64("now_ms")?,
        random: parse_random(fields)?,
    })
}

fn parse_response(fields: &Fields) -> Result<Input, CoreError> {
    fields.reject_unknown(&["effect", "response", "type"])?;
    let effect = fields.u64("effect")?;
    let response_path = fields.path.key("response");
    let response = Fields::of(fields.required("response")?, &response_path)?;
    response.reject_unknown(&["content", "stop", "usage"])?;
    let result = parse_content(&response, effect)?;
    let stop = response
        .optional_string("stop")?
        .map(|name| {
            Stop::from_wire_name(name).ok_or_else(|| {
                invalid_input(&response_path.key("stop"), "must be end or truncated")
            })
        })
        .transpose()?;
    let usage_path = response_path.key("usage");
    let usage = response
        .optional("usage")
        .map(|usage| parse_usage(usage, &usage_path))
        .transpose()?;
    if stop.is_none() && usage.is_none() {
        return Ok(Input::ModelResult(result));
    }
    Ok(Input::ModelReply(ModelReply {
        result,
        stop,
        usage,
    }))
}

pub(crate) fn parse_usage(value: &Value, path: &Path) -> Result<Usage, CoreError> {
    let usage = Fields::of(value, path)?;
    usage.reject_unknown(&["estimated", "input_tokens", "output_tokens"])?;
    Ok(Usage {
        input_tokens: usage.u64("input_tokens")?,
        output_tokens: usage.u64("output_tokens")?,
        estimated: usage.optional_bool("estimated")?.unwrap_or(false),
    })
}

fn parse_http(fields: &Fields) -> Result<ModelHttp, CoreError> {
    fields.reject_unknown(&["effect", "http", "now_ms", "random", "type"])?;
    let http_path = fields.path.key("http");
    let http = Fields::of(fields.required("http")?, &http_path)?;
    http.reject_unknown(&["body", "headers", "status"])?;
    let status = u16::try_from(http.u64("status")?)
        .ok()
        .filter(|status| HTTP_STATUSES.contains(status))
        .ok_or_else(|| invalid_input(&http_path.key("status"), "must be an HTTP status code"))?;
    Ok(ModelHttp {
        effect: fields.u64("effect")?,
        status,
        headers: parse_headers(http.required("headers")?, &http_path.key("headers"))?,
        body: http.string("body")?.to_owned(),
        now_ms: fields.u64("now_ms")?,
        random: parse_random(fields)?,
    })
}

fn parse_headers(value: &Value, path: &Path) -> Result<BTreeMap<String, String>, CoreError> {
    value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?
        .iter()
        .map(|(name, header)| {
            let header_path = path.key(name);
            if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
                return Err(invalid_input(
                    &header_path,
                    "header names must be lowercase",
                ));
            }
            let header = header
                .as_str()
                .ok_or_else(|| invalid_input(&header_path, "must be a string"))?;
            Ok((name.clone(), header.to_owned()))
        })
        .collect()
}

fn parse_host_failure(fields: &Fields) -> Result<ModelFailure, CoreError> {
    fields.reject_unknown(&["effect", "failure", "random", "type"])?;
    let class = match fields.string("failure")? {
        "timeout" => Class::Timeout,
        "connection" => Class::Connection,
        "too_large" => Class::InvalidResponse,
        _ => {
            return Err(invalid_input(
                &fields.path.key("failure"),
                "must be timeout, connection or too_large",
            ));
        }
    };
    Ok(ModelFailure {
        effect: fields.u64("effect")?,
        failure: Failure {
            class,
            status: None,
            code: None,
            retry_after_ms: None,
            usage: None,
        },
        random: parse_random(fields)?,
    })
}

pub(crate) fn parse_random(fields: &Fields) -> Result<u32, CoreError> {
    u32::try_from(fields.u64("random")?).map_err(|_| {
        invalid_input(
            &fields.path.key("random"),
            &format!("must be at most {}", u32::MAX),
        )
    })
}

fn parse_content(response: &Fields, effect: u64) -> Result<ModelResult, CoreError> {
    let content_path = response.path.key("content");
    let parts = response
        .array("content")?
        .iter()
        .enumerate()
        .map(|(index, part)| parse_part(part, &content_path.index(index)))
        .collect::<Result<Vec<_>, _>>()?;
    let tool_call_ids = parts
        .iter()
        .enumerate()
        .filter_map(|(index, part)| match part {
            Part::ToolCall { id, .. } => Some((index, id.as_str())),
            Part::Text { .. } | Part::Opaque { .. } => None,
        });
    if let Some((index, problem)) = first_unusable_call_id(tool_call_ids) {
        return Err(invalid_input(&content_path.index(index).key("id"), problem));
    }
    Ok(ModelResult {
        effect,
        content_json: canonical::encode(response.required("content")?),
        parts,
    })
}

fn parse_part(value: &Value, path: &Path) -> Result<Part, CoreError> {
    let fields = Fields::of(value, path)?;
    match fields.string("type")? {
        "text" => {
            fields.reject_unknown(&["text", "type"])?;
            Ok(Part::Text {
                text: fields.string("text")?.to_owned(),
            })
        }
        "tool_call" => {
            fields.reject_unknown(&["arguments", "id", "name", "type"])?;
            Ok(Part::ToolCall {
                id: fields.string("id")?.to_owned(),
                name: fields.string("name")?.to_owned(),
                arguments: canonical::encode(fields.required("arguments")?),
            })
        }
        "opaque" => {
            fields.reject_unknown(&["provider", "type", "value"])?;
            let provider = Provider::from_wire_name(fields.string("provider")?)
                .ok_or_else(|| invalid_input(&path.key("provider"), Provider::RULE))?;
            Ok(Part::Opaque {
                provider,
                value: canonical::encode(fields.object("value")?),
            })
        }
        _ => Err(invalid_input(&path.key("type"), "unknown part type")),
    }
}

pub(crate) fn parse_tool_result(fields: &Fields) -> Result<ToolResult, CoreError> {
    fields.reject_unknown(&["effect", "error", "output", "type"])?;
    let effect = fields.u64("effect")?;
    let outcome = match (fields.optional("output"), fields.optional("error")) {
        (Some(output), None) => ToolOutcome::Output(canonical::encode(output)),
        (None, Some(error)) => {
            let error_path = fields.path.key("error");
            let error = Fields::of(error, &error_path)?;
            error.reject_unknown(&["message"])?;
            ToolOutcome::Error {
                message: error.string("message")?.to_owned(),
            }
        }
        _ => {
            return Err(invalid_input(
                fields.path,
                "exactly one of output, error is required",
            ));
        }
    };
    Ok(ToolResult { effect, outcome })
}

fn parse_tool_interrupted(fields: &Fields) -> Result<u64, CoreError> {
    fields.reject_unknown(&["effect", "type"])?;
    fields.u64("effect")
}

pub(crate) fn parse_approval(fields: &Fields) -> Result<Approval, CoreError> {
    fields.reject_unknown(&["actor", "approved", "effect", "reason", "type"])?;
    Ok(Approval {
        effect: fields.u64("effect")?,
        approved: fields.bool("approved")?,
        reason: fields.optional_string("reason")?.map(str::to_owned),
        actor: parse_actor(fields)?,
    })
}

pub(crate) fn parse_child_result(fields: &Fields) -> Result<ChildResult, CoreError> {
    parse_child_outcome(fields, parse_reported_spent)
}

pub(crate) fn parse_child_returned(fields: &Fields) -> Result<ChildResult, CoreError> {
    parse_child_outcome(fields, parse_journaled_spent)
}

fn parse_child_outcome(
    fields: &Fields,
    parse_spent: fn(&Value, &Path) -> Result<Spent, CoreError>,
) -> Result<ChildResult, CoreError> {
    let effect = fields.u64("effect")?;
    let spent = || parse_spent(fields.required("spent")?, &fields.path.key("spent"));
    let outcome = match fields.string("status")? {
        "completed" => {
            fields.reject_unknown(&[
                "effect",
                "handed_off_to",
                "output",
                "spent",
                "status",
                "type",
            ])?;
            ChildOutcome::Completed {
                output: fields.string("output")?.to_owned(),
                spent: spent()?,
                handed_off_to: parse_handed_off_to(fields)?,
            }
        }
        "stopped" => {
            fields.reject_unknown(&[
                "code",
                "effect",
                "handed_off_to",
                "spent",
                "status",
                "type",
            ])?;
            ChildOutcome::Stopped {
                code: fields.non_empty_string("code")?.to_owned(),
                spent: spent()?,
                handed_off_to: parse_handed_off_to(fields)?,
            }
        }
        "refused" => {
            fields.reject_unknown(&["code", "effect", "status", "type"])?;
            ChildOutcome::Refused {
                code: fields.non_empty_string("code")?.to_owned(),
            }
        }
        "suspended" => {
            fields.reject_unknown(&["approvals", "effect", "spent", "status", "type"])?;
            spent()?;
            ChildOutcome::Suspended {
                approvals: parse_pending_approvals(fields)?,
            }
        }
        _ => {
            return Err(invalid_input(
                &fields.path.key("status"),
                "must be completed, stopped, suspended or refused",
            ));
        }
    };
    Ok(ChildResult { effect, outcome })
}

pub(crate) fn parse_child_created(fields: &Fields) -> Result<ChildCreated, CoreError> {
    fields.reject_unknown(&["effect", "type"])?;
    Ok(ChildCreated {
        effect: fields.u64("effect")?,
    })
}

pub(crate) fn parse_child_suspended(fields: &Fields) -> Result<ChildResult, CoreError> {
    fields.reject_unknown(&["approvals", "effect"])?;
    Ok(ChildResult {
        effect: fields.u64("effect")?,
        outcome: ChildOutcome::Suspended {
            approvals: parse_pending_approvals(fields)?,
        },
    })
}

fn parse_reported_spent(value: &Value, path: &Path) -> Result<Spent, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["model_calls", "steps", "tokens", "tools"])?;
    check_calls_by_tool(fields.required("tools")?, &path.key("tools"))?;
    spent_counters(&fields)
}

fn parse_journaled_spent(value: &Value, path: &Path) -> Result<Spent, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["model_calls", "steps", "tokens"])?;
    spent_counters(&fields)
}

fn spent_counters(fields: &Fields) -> Result<Spent, CoreError> {
    Ok(Spent {
        model_calls: fields.u64("model_calls")?,
        steps: fields.u64("steps")?,
        tokens: fields.u64("tokens")?,
    })
}

fn check_calls_by_tool(value: &Value, path: &Path) -> Result<(), CoreError> {
    let calls_by_tool = value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?;
    if calls_by_tool.len() > MAX_TOOLS_V1 {
        return Err(invalid_input(path, &max_tools_rule()));
    }
    for (tool, calls) in calls_by_tool {
        if !TOOL_NAME_TOKEN.accepts(tool) {
            return Err(invalid_input(&path.key(tool), &TOOL_NAME_TOKEN.rule()));
        }
        if !calls.is_u64() {
            return Err(invalid_input(
                &path.key(tool),
                "must be a non-negative integer",
            ));
        }
    }
    Ok(())
}

fn parse_pending_approvals(fields: &Fields) -> Result<Vec<PendingApproval>, CoreError> {
    let path = fields.path.key("approvals");
    fields
        .array("approvals")?
        .iter()
        .enumerate()
        .map(|(index, approval)| {
            let approval_path = path.index(index);
            let approval = Fields::of(approval, &approval_path)?;
            approval.reject_unknown(&["call_id", "run_id"])?;
            Ok(PendingApproval {
                run_id: approval.token("run_id", &RUN_ID_TOKEN)?.to_owned(),
                call_id: approval.string("call_id")?.to_owned(),
            })
        })
        .collect()
}

fn parse_handed_off_to(fields: &Fields) -> Result<Vec<String>, CoreError> {
    if fields.optional("handed_off_to").is_none() {
        return Ok(Vec::new());
    }
    let path = fields.path.key("handed_off_to");
    fields
        .array("handed_off_to")?
        .iter()
        .enumerate()
        .map(|(index, run_id)| {
            run_id
                .as_str()
                .filter(|run_id| RUN_ID_TOKEN.accepts(run_id))
                .map(str::to_owned)
                .ok_or_else(|| invalid_input(&path.index(index), &RUN_ID_TOKEN.rule()))
        })
        .collect()
}

pub(crate) const RUN_ID_TOKEN: TokenRule = TokenRule::new(128, "._:-");
const RESERVED_RUN_ID: &str = "reserved_run_id: the c- prefix is reserved for child runs";
pub(crate) const AGENT_NAME_TOKEN: TokenRule = TokenRule::new(48, "_-");
pub(crate) const UNKNOWN_AGENT: &str = "must name an agents entry";
const DUPLICATE_TOOL_NAME: &str = "duplicate tool name";
const HANDOFF_TOOL_PREFIX: &str = "handoff__";
const WORKFLOW_KEY: &str = "workflow";
const SEED_ROLE: &str = "role";
const SEED_TEXT: &str = "text";
const USER_ROLE: &str = "user";
const ASSISTANT_ROLE: &str = "assistant";
const TENANT_TOKEN: TokenRule = TokenRule::new(128, "._-");
pub(crate) const TOOL_NAME_TOKEN: TokenRule = TokenRule::new(64, "_-");
const USER_SECRET_NAME_TOKEN: TokenRule = TokenRule::new(64, "_-");
pub(crate) const MCP_SERVER_NAME_TOKEN: TokenRule = TokenRule::new(32, "-");
const MAX_TOOLS_V1: usize = 1024;

fn max_tools_rule() -> String {
    format!("must hold at most {MAX_TOOLS_V1} tools")
}

fn max_declared_tools_rule() -> String {
    format!("must hold at most {MAX_TOOLS_V1} tools together with tools")
}

const MAX_MARKS: usize = 32;
const POINTER_RULE: &str = "must be a JSON Pointer";
pub(crate) const DUPLICATE_KEY: &str = "duplicate key";
pub(crate) const UNKNOWN_FIELD: &str = "unknown field";
const ACTOR_MAX_CHARS: usize = 256;

fn is_provider(text: &str) -> bool {
    Provider::from_wire_name(text).is_some()
}

fn is_actor(text: &str) -> bool {
    (1..=ACTOR_MAX_CHARS).contains(&text.chars().count()) && !text.chars().any(char::is_control)
}

pub(crate) struct TokenRule {
    max_len: usize,
    punctuation: &'static str,
}

impl TokenRule {
    pub(crate) const fn new(max_len: usize, punctuation: &'static str) -> TokenRule {
        TokenRule {
            max_len,
            punctuation,
        }
    }

    pub(crate) fn accepts(&self, text: &str) -> bool {
        (1..=self.max_len).contains(&text.len())
            && text.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || self.punctuation.as_bytes().contains(&byte)
            })
    }

    pub(crate) fn pattern(&self) -> String {
        format!("^[A-Za-z0-9{}]{{1,{}}}$", self.punctuation, self.max_len)
    }

    pub(crate) fn rule(&self) -> String {
        let punctuation: String = self
            .punctuation
            .chars()
            .flat_map(|character| [' ', character])
            .collect();
        format!(
            "must be 1 to {} characters of A-Z a-z 0-9{punctuation}",
            self.max_len
        )
    }
}

const EMPTY_CALL_ID: &str = "must not be empty";
const DUPLICATE_CALL_ID: &str = "duplicate tool call id";

pub(crate) fn first_unusable_call_id<'s>(
    call_ids: impl IntoIterator<Item = (usize, &'s str)>,
) -> Option<(usize, &'static str)> {
    let mut seen = BTreeSet::new();
    call_ids.into_iter().find_map(|(index, id)| {
        if id.is_empty() {
            Some((index, EMPTY_CALL_ID))
        } else if !seen.insert(id) {
            Some((index, DUPLICATE_CALL_ID))
        } else {
            None
        }
    })
}

pub(crate) fn first_duplicate<'s>(
    items: impl IntoIterator<Item = (usize, &'s str)>,
) -> Option<usize> {
    let mut seen = BTreeSet::new();
    items
        .into_iter()
        .find(|(_, item)| !seen.insert(*item))
        .map(|(index, _)| index)
}

pub enum Path<'a> {
    Root,
    Key(&'a Path<'a>, &'a str),
    Index(&'a Path<'a>, usize),
}

impl<'a> Path<'a> {
    pub(crate) fn key(&'a self, key: &'a str) -> Path<'a> {
        Path::Key(self, key)
    }

    pub(crate) fn index(&'a self, index: usize) -> Path<'a> {
        Path::Index(self, index)
    }

    pub(crate) fn sibling(&'a self, key: &'a str) -> Path<'a> {
        match self {
            Path::Key(parent, _) => parent.key(key),
            _ => self.key(key),
        }
    }
}

impl fmt::Display for Path<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Path::Root => formatter.write_str("document"),
            Path::Key(Path::Root, key) => formatter.write_str(key),
            Path::Key(parent, key) => write!(formatter, "{parent}.{key}"),
            Path::Index(parent, index) => write!(formatter, "{parent}[{index}]"),
        }
    }
}

pub(crate) fn invalid_input(path: &Path, problem: &str) -> CoreError {
    CoreError {
        kind: ErrorKind::InvalidInput,
        message: format!("{path}: {problem}"),
        seq: None,
    }
}

pub(crate) fn unexpected(message: String) -> CoreError {
    CoreError {
        kind: ErrorKind::UnexpectedInput,
        message,
        seq: None,
    }
}

pub(crate) fn not_outstanding(effect: u64, effect_type: &str) -> CoreError {
    unexpected(format!(
        "effect: {effect} is not an outstanding {effect_type} effect"
    ))
}

pub(crate) fn input_type(input: &Input) -> &'static str {
    match input {
        Input::Start(_) => "start",
        Input::Resume(_) => "resume",
        Input::ModelResult(_)
        | Input::ModelReply(_)
        | Input::ModelHttp(_)
        | Input::ModelStreamEnd(_)
        | Input::ModelFailure(_) => "model_result",
        Input::ModelStream(_) => "model_stream",
        Input::ToolResult(_) => "tool_result",
        Input::ToolInterrupted(_) => "tool_interrupted",
        Input::Approval(_) => "approval",
        Input::Continue => "continue",
        Input::Close(_) => "close",
        Input::RedactionFailed(_) => "redaction_failed",
        Input::ChildResult(_) => "child_result",
        Input::ChildCreated(_) => "child_created",
    }
}

pub(crate) struct Fields<'a> {
    members: &'a Map<String, Value>,
    pub(crate) path: &'a Path<'a>,
    envelope: &'static [&'static str],
}

impl<'a> Fields<'a> {
    pub(crate) fn of(value: &'a Value, path: &'a Path<'a>) -> Result<Self, CoreError> {
        Fields::enveloped(value, path, &[])
    }

    pub(crate) fn enveloped(
        value: &'a Value,
        path: &'a Path<'a>,
        envelope: &'static [&'static str],
    ) -> Result<Self, CoreError> {
        let members = value
            .as_object()
            .ok_or_else(|| invalid_input(path, "must be an object"))?;
        Ok(Fields {
            members,
            path,
            envelope,
        })
    }

    pub(crate) fn reject_unknown(&self, allowed: &[&str]) -> Result<(), CoreError> {
        match self
            .members
            .keys()
            .find(|key| !allowed.contains(&key.as_str()) && !self.envelope.contains(&key.as_str()))
        {
            Some(key) => Err(invalid_input(&self.path.key(key), UNKNOWN_FIELD)),
            None => Ok(()),
        }
    }

    pub(crate) fn optional(&self, key: &'static str) -> Option<&'a Value> {
        self.members.get(key)
    }

    pub(crate) fn optional_v1(
        &self,
        version: u64,
        key: &'static str,
    ) -> Result<Option<&'a Value>, CoreError> {
        let value = self.optional(key);
        if value.is_some() {
            require_v1(version, &self.path.key(key))?;
        }
        Ok(value)
    }

    pub(crate) fn optional_v2(
        &self,
        version: u64,
        key: &'static str,
    ) -> Result<Option<&'a Value>, CoreError> {
        let value = self.optional(key);
        if value.is_some() {
            require_v2(version, &self.path.key(key))?;
        }
        Ok(value)
    }

    fn session(&self, version: u64) -> Result<Session, CoreError> {
        self.optional_v1(version, "session")?
            .map(|session| parse_session(session, &self.path.key("session")))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    pub(crate) fn required(&self, key: &'static str) -> Result<&'a Value, CoreError> {
        self.optional(key)
            .ok_or_else(|| invalid_input(&self.path.key(key), "is required"))
    }

    fn typed<T>(
        &self,
        key: &'static str,
        value: &'a Value,
        convert: impl FnOnce(&'a Value) -> Option<T>,
        expected: &str,
    ) -> Result<T, CoreError> {
        convert(value).ok_or_else(|| invalid_input(&self.path.key(key), expected))
    }

    pub(crate) fn string(&self, key: &'static str) -> Result<&'a str, CoreError> {
        self.typed(key, self.required(key)?, Value::as_str, "must be a string")
    }

    pub(crate) fn token(&self, key: &'static str, token: &TokenRule) -> Result<&'a str, CoreError> {
        let text = self.string(key)?;
        if token.accepts(text) {
            Ok(text)
        } else {
            Err(invalid_input(&self.path.key(key), &token.rule()))
        }
    }

    pub(crate) fn non_empty_string(&self, key: &'static str) -> Result<&'a str, CoreError> {
        let text = self.string(key)?;
        if text.is_empty() {
            Err(invalid_input(&self.path.key(key), "must not be empty"))
        } else {
            Ok(text)
        }
    }

    pub(crate) fn object(&self, key: &'static str) -> Result<&'a Value, CoreError> {
        self.typed(
            key,
            self.required(key)?,
            |value| value.is_object().then_some(value),
            "must be a JSON object",
        )
    }

    pub(crate) fn optional_string(&self, key: &'static str) -> Result<Option<&'a str>, CoreError> {
        self.optional(key)
            .map(|value| self.typed(key, value, Value::as_str, "must be a string"))
            .transpose()
    }

    fn bool(&self, key: &'static str) -> Result<bool, CoreError> {
        self.typed(
            key,
            self.required(key)?,
            Value::as_bool,
            "must be a boolean",
        )
    }

    fn optional_bool(&self, key: &'static str) -> Result<Option<bool>, CoreError> {
        self.optional(key)
            .map(|value| self.typed(key, value, Value::as_bool, "must be a boolean"))
            .transpose()
    }

    pub(crate) fn u64(&self, key: &'static str) -> Result<u64, CoreError> {
        self.typed(
            key,
            self.required(key)?,
            Value::as_u64,
            "must be a non-negative integer",
        )
    }

    pub(crate) fn optional_u64(&self, key: &'static str) -> Result<Option<u64>, CoreError> {
        self.optional(key)
            .map(|value| self.typed(key, value, Value::as_u64, "must be a non-negative integer"))
            .transpose()
    }

    pub(crate) fn array(&self, key: &'static str) -> Result<&'a [Value], CoreError> {
        self.typed(
            key,
            self.required(key)?,
            |value| value.as_array().map(Vec::as_slice),
            "must be an array",
        )
    }
}
