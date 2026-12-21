use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use crate::conformance_dir;
use crate::driver::ToolOutcome;

pub const COMPLETED: &str = "completed";
pub(crate) const STOPPED: &str = "stopped";
pub(crate) const SUSPENDED: &str = "suspended";

const TERMINAL_STATUSES: [&str; 3] = [COMPLETED, STOPPED, SUSPENDED];
const SCENARIO_FIELDS: &[&str] = &[
    "approvals",
    "crash_after_tool",
    "expect",
    "model",
    "result_order",
    "start",
];
const PROVIDER_SCENARIO_FIELDS: &[&str] = &[
    "approvals",
    "crash_after_tool",
    "expect",
    "model",
    "now_ms",
    "random",
    "result_order",
    "start",
];
const GOVERNANCE_SCENARIO_FIELDS: &[&str] = &[
    "agent_file",
    "approvals",
    "close",
    "crash_after_tool",
    "expect",
    "model",
    "now_ms",
    "random",
    "result_order",
    "session",
    "start",
    "tool_outputs",
];
const COMPOSITION_SCENARIO_FIELDS: &[&str] = &[
    "agent_file",
    "agents_model",
    "approvals",
    "close",
    "crash_after_entries",
    "expect",
    "memory",
    "model",
    "now_ms",
    "random",
    "result_order",
    "session",
    "start",
    "tool_outputs",
];
const DRIFT_SCENARIO_FIELDS: &[&str] = &[
    "approvals",
    "expect",
    "model",
    "now_ms",
    "random",
    "recorded_runtime",
    "start",
];
const APPROVAL_FIELDS: &[&str] = &["approved", "reason"];
const GOVERNANCE_APPROVAL_FIELDS: &[&str] = &["actor", "approved", "reason"];
const CLOSE_FIELDS: &[&str] = &["actor"];
const MEMORY_FIELDS: &[&str] = &["hits"];
const MEMORY_HIT_FIELDS: &[&str] = &["id", "metadata", "score", "text"];
pub(crate) const JOURNAL_VERSION_1: u64 = 1;
pub(crate) const JOURNAL_VERSION_2: u64 = 2;
const EXPECT_FIELDS: &[&str] = &["output", "tool_invocations"];
const STATUS_EXPECT_FIELDS: &[&str] = &["output", "reason", "status", "tool_invocations"];
const HTTP_FIELDS: &[&str] = &["body", "body_file", "headers", "status"];
const STREAM_FIELDS: &[&str] = &["batches", "headers", "status"];
const STREAM_EVENT_FIELDS: &[&str] = &["data", "event"];
const AGENT_FILE_FIELDS: &[&str] = &["format", "path"];
const WORKFLOW_AGENT_FILE_FIELDS: &[&str] = &["format", "path", "workflow"];
const AGENT_FILE_FORMATS: [&str; 2] = ["json", "yaml"];
const AGENT_FILES_DIR: &str = "agents";
const PROVIDER_FIXTURES_DIR: &str = "providers/provider";
const SCENARIOS_DIR: &str = "scenarios";
const SCENARIO_EXTENSION: &str = "json";
pub(crate) const GOLDENS_DIR: &str = "golden";
pub(crate) const GOLDEN_EXTENSION: &str = "jsonl";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suite {
    Core,
    Providers,
    Governance,
    Composition,
    Drift,
}

impl Suite {
    pub const ALL: [Suite; 5] = [
        Suite::Core,
        Suite::Providers,
        Suite::Governance,
        Suite::Composition,
        Suite::Drift,
    ];

    pub fn scenario_names(self) -> Result<Vec<String>, ScenarioError> {
        let dir = self.scenarios_dir();
        let unreadable = |error: io::Error| ScenarioError {
            scenario: dir.display().to_string(),
            problem: format!("cannot list the scenarios: {error}"),
        };
        let mut names = Vec::new();
        for entry in fs::read_dir(&dir).map_err(&unreadable)? {
            let path = entry.map_err(&unreadable)?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == SCENARIO_EXTENSION)
                && let Some(name) = path.file_stem()
            {
                names.push(name.to_string_lossy().into_owned());
            }
        }
        names.sort();
        Ok(names)
    }

    fn root(self) -> &'static Path {
        match self {
            Suite::Core => Path::new("core"),
            Suite::Providers => Path::new("providers"),
            Suite::Governance => Path::new("governance"),
            Suite::Composition => Path::new("composition"),
            Suite::Drift => Path::new("drift"),
        }
    }

    pub fn golden_relative_dir(self) -> PathBuf {
        self.root().join(GOLDENS_DIR)
    }

    pub fn golden_relative_path(self, scenario: &str) -> PathBuf {
        self.golden_relative_dir()
            .join(format!("{scenario}.{GOLDEN_EXTENSION}"))
    }

    pub fn run_golden_relative_dir(self, scenario: &str) -> PathBuf {
        self.golden_relative_dir().join(scenario)
    }

    pub fn run_golden_relative_path(self, scenario: &str, run_id: &str) -> PathBuf {
        self.run_golden_relative_dir(scenario)
            .join(format!("{run_id}.{GOLDEN_EXTENSION}"))
    }

    fn scenarios_dir(self) -> PathBuf {
        conformance_dir().join(self.root()).join(SCENARIOS_DIR)
    }

    fn scenario_path(self, scenario: &str) -> PathBuf {
        self.scenarios_dir()
            .join(format!("{scenario}.{SCENARIO_EXTENSION}"))
    }
}

#[derive(Clone, Debug)]
pub struct Scenario {
    pub name: String,
    pub suite: Suite,
    pub start: Value,
    pub model: Vec<ModelEntry>,
    pub approvals: BTreeMap<String, Approval>,
    pub result_order: Vec<String>,
    pub crash_after_tool: Option<String>,
    pub session: Option<Value>,
    pub tool_outputs: BTreeMap<String, ToolOutcome>,
    pub close: Option<Close>,
    pub agent_file: Option<AgentFile>,
    pub agents_model: BTreeMap<String, Vec<ModelEntry>>,
    pub memory_hits: BTreeMap<MemoryQuery, Vec<Value>>,
    pub crash_after_entries: BTreeMap<String, usize>,
    pub recorded_runtime: Option<Value>,
    pub expect: Expectation,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MemoryQuery {
    pub tenant: String,
    pub namespace: String,
    pub query: String,
}

#[derive(Clone, Debug)]
pub struct AgentFile {
    pub format: String,
    pub text: String,
    pub workflow: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Close {
    pub actor: Option<String>,
}

#[derive(Clone, Debug)]
pub enum ModelEntry {
    Response(Value),
    Http {
        http: Value,
        now_ms: u64,
        random: u32,
    },
    Failure {
        failure: String,
        random: u32,
    },
    Stream {
        batches: Vec<Value>,
        status: u64,
        headers: Value,
        now_ms: u64,
        random: u32,
    },
}

impl ModelEntry {
    pub fn stream_inputs(&self, effect: u64) -> Vec<Value> {
        match self {
            ModelEntry::Stream { batches, .. } => batches
                .iter()
                .map(|events| json!({"type": "model_stream", "effect": effect, "events": events}))
                .collect(),
            _ => Vec::new(),
        }
    }

    pub fn model_result(&self, effect: u64) -> Value {
        match self {
            ModelEntry::Stream {
                status,
                headers,
                now_ms,
                random,
                ..
            } => {
                json!({"type": "model_result", "effect": effect, "stream_end": {"status": status, "headers": headers}, "now_ms": now_ms, "random": random})
            }
            ModelEntry::Response(response) => {
                json!({"type": "model_result", "effect": effect, "response": response})
            }
            ModelEntry::Http {
                http,
                now_ms,
                random,
            } => {
                json!({"type": "model_result", "effect": effect, "http": http, "now_ms": now_ms, "random": random})
            }
            ModelEntry::Failure { failure, random } => {
                json!({"type": "model_result", "effect": effect, "failure": failure, "random": random})
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Approval {
    pub approved: bool,
    pub reason: Option<String>,
    pub actor: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Expectation {
    pub status: String,
    pub reason: Option<String>,
    pub output: Option<String>,
    pub tool_invocations: BTreeMap<String, usize>,
}

#[derive(Debug)]
pub struct ScenarioError {
    scenario: String,
    problem: String,
}

impl fmt::Display for ScenarioError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "scenario {}: {}", self.scenario, self.problem)
    }
}

impl Error for ScenarioError {}

struct HostInputs {
    random: u32,
    now_ms: u64,
}

impl Scenario {
    pub fn load(name: &str) -> Result<Scenario, ScenarioError> {
        load(Suite::Core, name)
    }

    pub fn load_providers(name: &str) -> Result<Scenario, ScenarioError> {
        load(Suite::Providers, name)
    }

    pub fn load_governance(name: &str) -> Result<Scenario, ScenarioError> {
        load(Suite::Governance, name)
    }

    pub fn load_composition(name: &str) -> Result<Scenario, ScenarioError> {
        load(Suite::Composition, name)
    }

    pub fn load_drift(name: &str) -> Result<Scenario, ScenarioError> {
        load(Suite::Drift, name)
    }

    pub fn load_suite(suite: Suite) -> Result<Vec<Scenario>, ScenarioError> {
        suite
            .scenario_names()?
            .iter()
            .map(|name| load(suite, name))
            .collect()
    }

    pub fn replies(&self, agent: &str) -> &[ModelEntry] {
        if root_agent(&self.start) == Some(agent) {
            return &self.model;
        }
        self.agents_model.get(agent).map_or(&[], Vec::as_slice)
    }

    pub fn parse(name: &str, text: &str) -> Result<Scenario, ScenarioError> {
        parse(Suite::Core, name, text)
    }

    pub fn parse_providers(name: &str, text: &str) -> Result<Scenario, ScenarioError> {
        parse(Suite::Providers, name, text)
    }

    pub fn parse_governance(name: &str, text: &str) -> Result<Scenario, ScenarioError> {
        parse(Suite::Governance, name, text)
    }

    pub fn parse_drift(name: &str, text: &str) -> Result<Scenario, ScenarioError> {
        parse(Suite::Drift, name, text)
    }
}

fn load(suite: Suite, name: &str) -> Result<Scenario, ScenarioError> {
    let path = suite.scenario_path(name);
    let text = fs::read_to_string(&path).map_err(|error| ScenarioError {
        scenario: name.to_owned(),
        problem: format!("cannot read {}: {error}", path.display()),
    })?;
    parse(suite, name, &text)
}

fn parse(suite: Suite, name: &str, text: &str) -> Result<Scenario, ScenarioError> {
    parse_scenario(suite, name, text).map_err(|problem| ScenarioError {
        scenario: name.to_owned(),
        problem,
    })
}

fn parse_scenario(suite: Suite, name: &str, text: &str) -> Result<Scenario, String> {
    let root: Value =
        serde_json::from_str(text).map_err(|error| format!("invalid JSON: {error}"))?;
    let root = object(&root, "scenario")?;
    let (known_fields, approval_fields) = match suite {
        Suite::Core => (SCENARIO_FIELDS, APPROVAL_FIELDS),
        Suite::Providers => (PROVIDER_SCENARIO_FIELDS, APPROVAL_FIELDS),
        Suite::Governance => (GOVERNANCE_SCENARIO_FIELDS, GOVERNANCE_APPROVAL_FIELDS),
        Suite::Composition => (COMPOSITION_SCENARIO_FIELDS, GOVERNANCE_APPROVAL_FIELDS),
        Suite::Drift => (DRIFT_SCENARIO_FIELDS, GOVERNANCE_APPROVAL_FIELDS),
    };
    only_fields(root, known_fields, "scenario")?;
    let start = required(root, "start", "scenario")?;
    let start_fields = object(start, "start")?;
    let journal_version = match suite {
        Suite::Core | Suite::Providers => None,
        Suite::Governance | Suite::Drift => Some(JOURNAL_VERSION_1),
        Suite::Composition => Some(JOURNAL_VERSION_2),
    };
    if let Some(version) = journal_version
        && start_fields.get("v").and_then(Value::as_u64) != Some(version)
    {
        return Err(format!("start.v must be {version}"));
    }
    let entries = array(required(root, "model", "scenario")?, "model")?;
    let model = match suite {
        Suite::Core => entries.iter().cloned().map(ModelEntry::Response).collect(),
        Suite::Providers | Suite::Governance | Suite::Composition | Suite::Drift => {
            parse_model_entries(suite, entries, "model", &parse_host_inputs(root)?)?
        }
    };
    let agents_model = root
        .get("agents_model")
        .map(|agents| parse_agents_model(agents, start, &parse_host_inputs(root)?))
        .transpose()?
        .unwrap_or_default();
    let expect = required(root, "expect", "scenario")?;
    Ok(Scenario {
        name: name.to_owned(),
        suite,
        start: start.clone(),
        model,
        approvals: root
            .get("approvals")
            .map(|approvals| parse_approvals(approvals, approval_fields))
            .transpose()?
            .unwrap_or_default(),
        result_order: root
            .get("result_order")
            .map(parse_result_order)
            .transpose()?
            .unwrap_or_default(),
        crash_after_tool: root
            .get("crash_after_tool")
            .map(|call_id| string(call_id, "crash_after_tool"))
            .transpose()?,
        session: root
            .get("session")
            .map(|session| object(session, "session").map(|_| session.clone()))
            .transpose()?,
        tool_outputs: root
            .get("tool_outputs")
            .map(parse_tool_outputs)
            .transpose()?
            .unwrap_or_default(),
        close: root.get("close").map(parse_close).transpose()?,
        agent_file: root
            .get("agent_file")
            .map(|agent_file| parse_agent_file(suite, agent_file))
            .transpose()?,
        agents_model,
        memory_hits: root
            .get("memory")
            .map(parse_memory)
            .transpose()?
            .unwrap_or_default(),
        crash_after_entries: root
            .get("crash_after_entries")
            .map(parse_crash_after_entries)
            .transpose()?
            .unwrap_or_default(),
        recorded_runtime: match suite {
            Suite::Drift => Some(parse_recorded_runtime(root)?),
            Suite::Core | Suite::Providers | Suite::Governance | Suite::Composition => None,
        },
        expect: match suite {
            Suite::Core => parse_expectation(expect)?,
            Suite::Providers | Suite::Governance | Suite::Composition | Suite::Drift => {
                parse_status_expectation(expect)?
            }
        },
    })
}

fn parse_recorded_runtime(root: &Map<String, Value>) -> Result<Value, String> {
    let runtime = required(root, "recorded_runtime", "scenario")?;
    object(runtime, "recorded_runtime")?;
    Ok(runtime.clone())
}

fn root_agent(start: &Value) -> Option<&str> {
    start["agent"]["name"].as_str()
}

fn parse_model_entries(
    suite: Suite,
    entries: &[Value],
    at: &str,
    host: &HostInputs,
) -> Result<Vec<ModelEntry>, String> {
    entries
        .iter()
        .enumerate()
        .map(|(index, entry)| parse_model_entry(suite, &format!("{at}[{index}]"), entry, host))
        .collect()
}

fn parse_agents_model(
    value: &Value,
    start: &Value,
    host: &HostInputs,
) -> Result<BTreeMap<String, Vec<ModelEntry>>, String> {
    object(value, "agents_model")?
        .iter()
        .map(|(agent, entries)| {
            let at = format!("agents_model.{agent}");
            if root_agent(start) == Some(agent.as_str()) {
                return Err(format!("{at}: the root agent's replies belong in model"));
            }
            let entries = parse_model_entries(Suite::Composition, array(entries, &at)?, &at, host)?;
            Ok((agent.clone(), entries))
        })
        .collect()
}

fn parse_memory(value: &Value) -> Result<BTreeMap<MemoryQuery, Vec<Value>>, String> {
    let fields = object(value, "memory")?;
    only_fields(fields, MEMORY_FIELDS, "memory")?;
    let mut hits = BTreeMap::new();
    for (tenant, namespaces) in object(required(fields, "hits", "memory")?, "memory.hits")? {
        let at = format!("memory.hits.{tenant}");
        for (namespace, queries) in object(namespaces, &at)? {
            let at = format!("{at}.{namespace}");
            for (query, scripted) in object(queries, &at)? {
                let at = format!("{at}.{query}");
                let scripted = array(scripted, &at)?
                    .iter()
                    .enumerate()
                    .map(|(index, hit)| parse_memory_hit(hit, &format!("{at}[{index}]")))
                    .collect::<Result<_, String>>()?;
                let key = MemoryQuery {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                    query: query.clone(),
                };
                hits.insert(key, scripted);
            }
        }
    }
    Ok(hits)
}

fn parse_memory_hit(value: &Value, at: &str) -> Result<Value, String> {
    let fields = object(value, at)?;
    only_fields(fields, MEMORY_HIT_FIELDS, at)?;
    string(required(fields, "id", at)?, &format!("{at}.id"))?;
    string(required(fields, "text", at)?, &format!("{at}.text"))?;
    object(required(fields, "metadata", at)?, &format!("{at}.metadata"))?;
    if !required(fields, "score", at)?.is_number() {
        return Err(format!("{at}.score must be a number"));
    }
    Ok(value.clone())
}

fn parse_crash_after_entries(value: &Value) -> Result<BTreeMap<String, usize>, String> {
    object(value, "crash_after_entries")?
        .iter()
        .map(|(run_id, entries)| {
            entries
                .as_u64()
                .and_then(|entries| usize::try_from(entries).ok())
                .filter(|&entries| entries > 0)
                .map(|entries| (run_id.clone(), entries))
                .ok_or_else(|| format!("crash_after_entries.{run_id} must be a positive count"))
        })
        .collect()
}

fn parse_host_inputs(root: &Map<String, Value>) -> Result<HostInputs, String> {
    let random = required(root, "random", "scenario")?
        .as_u64()
        .and_then(|random| u32::try_from(random).ok())
        .ok_or_else(|| "scenario.random must be a u32".to_owned())?;
    let now_ms = required(root, "now_ms", "scenario")?
        .as_u64()
        .ok_or_else(|| "scenario.now_ms must be a u64".to_owned())?;
    Ok(HostInputs { random, now_ms })
}

fn parse_model_entry(
    suite: Suite,
    at: &str,
    entry: &Value,
    host: &HostInputs,
) -> Result<ModelEntry, String> {
    let fields = object(entry, at)?;
    if matches!(suite, Suite::Governance | Suite::Composition)
        && let Some(stream) = fields.get("stream")
    {
        only_fields(fields, &["stream"], at)?;
        return parse_stream(stream, &format!("{at}.stream"), host);
    }
    if let Some(http) = fields.get("http") {
        only_fields(fields, &["http"], at)?;
        return Ok(ModelEntry::Http {
            http: parse_http(http, &format!("{at}.http"))?,
            now_ms: host.now_ms,
            random: host.random,
        });
    }
    if let Some(failure) = fields.get("failure") {
        only_fields(fields, &["failure"], at)?;
        return Ok(ModelEntry::Failure {
            failure: string(failure, &format!("{at}.failure"))?,
            random: host.random,
        });
    }
    Ok(ModelEntry::Response(entry.clone()))
}

fn parse_stream(value: &Value, at: &str, host: &HostInputs) -> Result<ModelEntry, String> {
    let fields = object(value, at)?;
    only_fields(fields, STREAM_FIELDS, at)?;
    let batches = array(required(fields, "batches", at)?, &format!("{at}.batches"))?
        .iter()
        .enumerate()
        .map(|(index, batch)| parse_stream_batch(batch, &format!("{at}.batches[{index}]")))
        .collect::<Result<_, String>>()?;
    Ok(ModelEntry::Stream {
        batches,
        status: status(fields, at)?,
        headers: Value::Object(headers(fields, at)?.clone()),
        now_ms: host.now_ms,
        random: host.random,
    })
}

fn parse_stream_batch(value: &Value, at: &str) -> Result<Value, String> {
    for (index, event) in array(value, at)?.iter().enumerate() {
        let at = format!("{at}[{index}]");
        let fields = object(event, &at)?;
        only_fields(fields, STREAM_EVENT_FIELDS, &at)?;
        for key in STREAM_EVENT_FIELDS {
            string(required(fields, key, &at)?, &format!("{at}.{key}"))?;
        }
    }
    Ok(value.clone())
}

fn status(fields: &Map<String, Value>, at: &str) -> Result<u64, String> {
    required(fields, "status", at)?
        .as_u64()
        .ok_or_else(|| format!("{at}.status must be an unsigned integer"))
}

fn headers<'v>(fields: &'v Map<String, Value>, at: &str) -> Result<&'v Map<String, Value>, String> {
    object(required(fields, "headers", at)?, &format!("{at}.headers"))
}

fn parse_http(value: &Value, at: &str) -> Result<Value, String> {
    let fields = object(value, at)?;
    only_fields(fields, HTTP_FIELDS, at)?;
    let status = status(fields, at)?;
    let headers = headers(fields, at)?;
    let body = match (fields.get("body"), fields.get("body_file")) {
        (Some(body), None) => string(body, &format!("{at}.body"))?,
        (None, Some(file)) => provider_fixture(&string(file, &format!("{at}.body_file"))?, at)?,
        _ => return Err(format!("{at} needs exactly one of body and body_file")),
    };
    Ok(json!({"status": status, "headers": headers, "body": body}))
}

fn provider_fixture(name: &str, at: &str) -> Result<String, String> {
    if Path::new(name).file_name().and_then(|file| file.to_str()) != Some(name) {
        return Err(format!(
            "{at}.body_file must be a file name in {PROVIDER_FIXTURES_DIR}"
        ));
    }
    let path = conformance_dir().join(PROVIDER_FIXTURES_DIR).join(name);
    fs::read_to_string(&path).map_err(|error| format!("cannot read {}: {error}", path.display()))
}

fn parse_approvals(value: &Value, known: &[&str]) -> Result<BTreeMap<String, Approval>, String> {
    object(value, "approvals")?
        .iter()
        .map(|(call_id, approval)| {
            let at = format!("approvals.{call_id}");
            let fields = object(approval, &at)?;
            only_fields(fields, known, &at)?;
            let approved = required(fields, "approved", &at)?
                .as_bool()
                .ok_or_else(|| format!("{at}.approved must be a boolean"))?;
            Ok((
                call_id.clone(),
                Approval {
                    approved,
                    reason: optional_string(fields, "reason", &at)?,
                    actor: optional_string(fields, "actor", &at)?,
                },
            ))
        })
        .collect()
}

fn parse_tool_outputs(value: &Value) -> Result<BTreeMap<String, ToolOutcome>, String> {
    object(value, "tool_outputs")?
        .iter()
        .map(|(call_id, scripted)| {
            let at = format!("tool_outputs.{call_id}");
            let fields = object(scripted, &at)?;
            only_fields(fields, &["error", "output"], &at)?;
            let outcome = match (fields.get("output"), fields.get("error")) {
                (Some(output), None) => Ok(output.clone()),
                (None, Some(error)) => Err(string(error, &format!("{at}.error"))?),
                _ => return Err(format!("{at} needs exactly one of output and error")),
            };
            Ok((call_id.clone(), outcome))
        })
        .collect()
}

fn parse_close(value: &Value) -> Result<Close, String> {
    let fields = object(value, "close")?;
    only_fields(fields, CLOSE_FIELDS, "close")?;
    Ok(Close {
        actor: optional_string(fields, "actor", "close")?,
    })
}

fn parse_agent_file(suite: Suite, value: &Value) -> Result<AgentFile, String> {
    let fields = object(value, "agent_file")?;
    let known = match suite {
        Suite::Composition => WORKFLOW_AGENT_FILE_FIELDS,
        Suite::Core | Suite::Providers | Suite::Governance | Suite::Drift => AGENT_FILE_FIELDS,
    };
    only_fields(fields, known, "agent_file")?;
    let format = string(
        required(fields, "format", "agent_file")?,
        "agent_file.format",
    )?;
    if !AGENT_FILE_FORMATS.contains(&format.as_str()) {
        return Err(format!(
            "agent_file.format must be {}",
            AGENT_FILE_FORMATS.join(" or ")
        ));
    }
    let path = string(required(fields, "path", "agent_file")?, "agent_file.path")?;
    let in_agents_dir = Path::new(&path)
        .strip_prefix(AGENT_FILES_DIR)
        .is_ok_and(|file| file.components().count() == 1 && file.file_name().is_some());
    if !in_agents_dir {
        return Err(format!(
            "agent_file.path must be {AGENT_FILES_DIR}/{{file}}"
        ));
    }
    let path = conformance_dir().join(suite.root()).join(path);
    let text = fs::read_to_string(&path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    Ok(AgentFile {
        format,
        text,
        workflow: optional_string(fields, "workflow", "agent_file")?,
    })
}

fn optional_string(
    fields: &Map<String, Value>,
    key: &str,
    at: &str,
) -> Result<Option<String>, String> {
    fields
        .get(key)
        .map(|value| string(value, &format!("{at}.{key}")))
        .transpose()
}

fn parse_result_order(value: &Value) -> Result<Vec<String>, String> {
    array(value, "result_order")?
        .iter()
        .enumerate()
        .map(|(index, call_id)| string(call_id, &format!("result_order[{index}]")))
        .collect()
}

fn parse_expectation(value: &Value) -> Result<Expectation, String> {
    let fields = object(value, "expect")?;
    only_fields(fields, EXPECT_FIELDS, "expect")?;
    Ok(Expectation {
        status: COMPLETED.to_owned(),
        reason: None,
        output: Some(string(
            required(fields, "output", "expect")?,
            "expect.output",
        )?),
        tool_invocations: parse_tool_invocations(fields)?,
    })
}

fn parse_status_expectation(value: &Value) -> Result<Expectation, String> {
    let fields = object(value, "expect")?;
    only_fields(fields, STATUS_EXPECT_FIELDS, "expect")?;
    let status = string(required(fields, "status", "expect")?, "expect.status")?;
    if !TERMINAL_STATUSES.contains(&status.as_str()) {
        return Err(format!(
            "expect.status must be one of {}",
            TERMINAL_STATUSES.join(", ")
        ));
    }
    let output = match (status.as_str(), fields.get("output")) {
        (COMPLETED, output) => Some(string(
            output.ok_or("expect.output is required for completed runs")?,
            "expect.output",
        )?),
        (_, None) => None,
        (_, Some(_)) => return Err("expect.output only for completed runs".to_owned()),
    };
    Ok(Expectation {
        status,
        reason: fields
            .get("reason")
            .map(|reason| string(reason, "expect.reason"))
            .transpose()?,
        output,
        tool_invocations: parse_tool_invocations(fields)?,
    })
}

fn parse_tool_invocations(fields: &Map<String, Value>) -> Result<BTreeMap<String, usize>, String> {
    object(
        required(fields, "tool_invocations", "expect")?,
        "expect.tool_invocations",
    )?
    .iter()
    .map(|(call_id, count)| {
        count
            .as_u64()
            .and_then(|count| usize::try_from(count).ok())
            .map(|count| (call_id.clone(), count))
            .ok_or_else(|| format!("expect.tool_invocations.{call_id} must be a count"))
    })
    .collect()
}

fn object<'v>(value: &'v Value, at: &str) -> Result<&'v Map<String, Value>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{at} must be an object"))
}

fn array<'v>(value: &'v Value, at: &str) -> Result<&'v Vec<Value>, String> {
    value
        .as_array()
        .ok_or_else(|| format!("{at} must be an array"))
}

fn string(value: &Value, at: &str) -> Result<String, String> {
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("{at} must be a string"))
}

fn required<'v>(fields: &'v Map<String, Value>, key: &str, at: &str) -> Result<&'v Value, String> {
    fields
        .get(key)
        .ok_or_else(|| format!("{at}.{key} is required"))
}

fn only_fields(fields: &Map<String, Value>, known: &[&str], at: &str) -> Result<(), String> {
    match fields.keys().find(|key| !known.contains(&key.as_str())) {
        Some(key) => Err(format!("{at}.{key} is not a known field")),
        None => Ok(()),
    }
}
