use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::error::Category;
use serde_json::{Map, Value};

use crate::canonical::{self, Canonical};
use crate::mcp;
use crate::memory;
use crate::permissions::parse_permissions;
use crate::protocol::{
    AGENT_NAME_TOKEN, CoreError, DUPLICATE_KEY, ErrorKind, Fields, JOURNAL_V2, Path,
    TOOL_NAME_TOKEN, UNKNOWN_AGENT, UNKNOWN_FIELD, first_duplicate, invalid_input,
};
use crate::runtime::{check_depth, parse_runtime};
use crate::schema::check_schema;
use crate::tree::{self, GraphFault, MAX_CHILDREN_KEY, MAX_HOPS_KEY, STEP_CHILD_DEPTH, TreeCaps};
use crate::workflow::{KnownNames, parse_workflow_naming};
use crate::yaml;

pub const SCHEMA_VERSIONS: [u64; 2] = [SCHEMA_V1, SCHEMA_V2];
pub const TEXT_MAX_BYTES: usize = 1024 * 1024;
pub const FILE_KEYS: [&str; 12] = [
    "budgets",
    "fallback",
    "instructions",
    "mcp_servers",
    "model",
    "models",
    "name",
    "permissions",
    "retry",
    SCHEMA_VERSION,
    "tools",
    "trim_margin_pct",
];
pub const FILE_KEYS_V2: [&str; 19] = [
    AGENTS,
    AS_TOOLS,
    "budgets",
    "fallback",
    HANDOFFS,
    "instructions",
    MAX_CHILDREN_KEY,
    MAX_HOPS_KEY,
    "mcp_servers",
    MEMORY,
    "model",
    "models",
    "name",
    "permissions",
    "retry",
    SCHEMA_VERSION,
    "tools",
    "trim_margin_pct",
    WORKFLOWS,
];

const AGENTS: &str = "agents";
const AS_TOOLS: &str = "as_tools";
const HANDOFFS: &str = "handoffs";
const MEMORY: &str = "memory";
const WORKFLOWS: &str = "workflows";
const SCHEMA_VERSION: &str = "schema_version";
const SCHEMA_V1: u64 = 1;
const SCHEMA_V2: u64 = 2;
const SYSTEM_KEYS: [&str; 3] = [AGENTS, SCHEMA_VERSION, WORKFLOWS];
const SUB_AGENT_KEYS: [&str; 15] = [
    AS_TOOLS,
    "budgets",
    "fallback",
    HANDOFFS,
    "instructions",
    MAX_CHILDREN_KEY,
    MAX_HOPS_KEY,
    "mcp_servers",
    MEMORY,
    "model",
    "models",
    "permissions",
    "retry",
    "tools",
    "trim_margin_pct",
];
const AS_TOOL_KEYS: [&str; 4] = ["agent", "description", "name", "parameters"];
const MEMORY_KEYS: [&str; 2] = ["name", "namespace"];
const WORKFLOW_NAME: &str = "name";
const WORKFLOW_MCP_SERVERS: &str = "mcp_servers";
const ROOT_DEPTH: u8 = 0;
const RUNTIME_KEYS: [&str; 5] = ["budgets", "fallback", "models", "retry", "trim_margin_pct"];
const MISSING_TOOL: &str = "must name a host tool";
const MISSING_SERVER: &str = "must name a host MCP server";
const MISSING_MEMORY: &str = "must name a host memory";
const NO_SYSTEM: &str = "must define an agent or a workflow";
const ROOT_REPEATED: &str = "must not repeat the root agent name";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Json,
    Yaml,
}

impl Format {
    pub fn from_wire_name(name: &str) -> Option<Format> {
        match name {
            "json" => Some(Format::Json),
            "yaml" => Some(Format::Yaml),
            _ => None,
        }
    }
}

pub fn load(
    format: Format,
    text: &str,
    tools: &[&str],
    mcp_servers: &[&str],
    memories: &[&str],
) -> Result<Canonical, CoreError> {
    if text.len() > TEXT_MAX_BYTES {
        return Err(invalid_input(
            &Path::Root,
            &format!("must be at most {TEXT_MAX_BYTES} bytes"),
        ));
    }
    let mut document = match format {
        Format::Json => parse_json(text)?,
        Format::Yaml => yaml::parse(text)?,
    };
    let host = Host {
        tools: tools.iter().copied().collect(),
        mcp_servers: mcp_servers.iter().copied().collect(),
        memories: memories.iter().copied().collect(),
    };
    validate(&document, &host)?;
    if let Some(members) = document.as_object_mut() {
        members.remove(SCHEMA_VERSION);
    }
    Ok(canonical::encode(&document))
}

struct Host<'a> {
    tools: BTreeSet<&'a str>,
    mcp_servers: BTreeSet<&'a str>,
    memories: BTreeSet<&'a str>,
}

struct FileAgents<'a> {
    root: Option<&'a str>,
    as_tools: BTreeMap<&'a str, Vec<&'a str>>,
}

impl FileAgents<'_> {
    fn contains(&self, name: &str) -> bool {
        self.as_tools.contains_key(name)
    }

    fn check_graph<'s>(
        &'s self,
        chains: &mut BTreeMap<&'s str, usize>,
        start: &'s str,
    ) -> Result<(), CoreError> {
        let edges_of = |name: &str| self.as_tools.get(name).map_or(&[][..], Vec::as_slice);
        let target_of = |target: &'s &str| -> &'s str { target };
        self.reject(tree::graph_fault(
            start, edges_of, target_of, ROOT_DEPTH, chains,
        ))
    }

    fn check_step_depth(
        &self,
        chains: &BTreeMap<&str, usize>,
        agent: &str,
    ) -> Result<(), CoreError> {
        self.reject(tree::depth_fault(agent, STEP_CHILD_DEPTH, chains[agent]))
    }

    fn reject(&self, fault: Option<GraphFault>) -> Result<(), CoreError> {
        let Some(fault) = fault else {
            return Ok(());
        };
        let root = Path::Root;
        let agents = root.key(AGENTS);
        let entry = agents.key(fault.agent());
        let at = if self.root == Some(fault.agent()) {
            &root
        } else {
            &entry
        };
        Err(fault.error(at))
    }
}

fn validate(document: &Value, host: &Host) -> Result<(), CoreError> {
    let root = Path::Root;
    let fields = Fields::of(document, &root)?;
    match check_schema_version(&fields)? {
        SCHEMA_V1 => validate_v1(&fields, host),
        _ => validate_v2(document, &fields, host),
    }
}

fn validate_v1(fields: &Fields, host: &Host) -> Result<(), CoreError> {
    fields.reject_unknown(&FILE_KEYS)?;
    fields.non_empty_string("name")?;
    check_agent(fields, host, false)
}

fn validate_v2(document: &Value, fields: &Fields, host: &Host) -> Result<(), CoreError> {
    fields.reject_unknown(&FILE_KEYS_V2)?;
    let root_name = if defines_root_agent(document) {
        Some(fields.token("name", &AGENT_NAME_TOKEN)?)
    } else {
        None
    };
    if root_name.is_none() && !defines_workflow(fields) {
        return Err(invalid_input(fields.path, NO_SYSTEM));
    }
    let agents_path = fields.path.key(AGENTS);
    let entries = fields
        .optional(AGENTS)
        .map(|agents| named_entries(agents, &agents_path))
        .transpose()?
        .unwrap_or_default();
    if let Some(repeated) = root_name.filter(|root| entries.iter().any(|(name, _)| name == root)) {
        return Err(invalid_input(&agents_path.key(repeated), ROOT_REPEATED));
    }
    let agents = FileAgents {
        root: root_name,
        as_tools: root_name
            .map(|root| (root, as_tool_targets(document)))
            .into_iter()
            .chain(
                entries
                    .iter()
                    .map(|&(name, agent)| (name, as_tool_targets(agent))),
            )
            .collect(),
    };
    if root_name.is_some() {
        check_composed_agent(fields, host, &agents)?;
    }
    for &(name, agent) in &entries {
        let path = agents_path.key(name);
        let entry = Fields::of(agent, &path)?;
        entry.reject_unknown(&SUB_AGENT_KEYS)?;
        check_composed_agent(&entry, host, &agents)?;
    }
    let mut chains = BTreeMap::new();
    for name in root_name
        .into_iter()
        .chain(entries.iter().map(|&(name, _)| name))
    {
        agents.check_graph(&mut chains, name)?;
    }
    let Some(workflows) = fields.optional(WORKFLOWS) else {
        return Ok(());
    };
    let workflows_path = fields.path.key(WORKFLOWS);
    for (name, workflow) in named_entries(workflows, &workflows_path)? {
        check_workflow(
            name,
            workflow,
            &workflows_path.key(name),
            host,
            &agents,
            &chains,
        )?;
    }
    Ok(())
}

fn defines_root_agent(document: &Value) -> bool {
    document.as_object().is_some_and(|members| {
        members
            .keys()
            .any(|key| !SYSTEM_KEYS.contains(&key.as_str()))
    })
}

fn defines_workflow(fields: &Fields) -> bool {
    fields.optional(WORKFLOWS).is_some_and(|workflows| {
        workflows
            .as_object()
            .is_none_or(|members| !members.is_empty())
    })
}

fn named_entries<'a>(
    value: &'a Value,
    path: &Path,
) -> Result<Vec<(&'a str, &'a Value)>, CoreError> {
    value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?
        .iter()
        .map(|(name, entry)| {
            if AGENT_NAME_TOKEN.accepts(name) {
                Ok((name.as_str(), entry))
            } else {
                Err(invalid_input(&path.key(name), &AGENT_NAME_TOKEN.rule()))
            }
        })
        .collect()
}

fn as_tool_targets(agent: &Value) -> Vec<&str> {
    agent
        .get(AS_TOOLS)
        .and_then(Value::as_array)
        .map_or_else(Vec::new, |as_tools| {
            as_tools
                .iter()
                .filter_map(|as_tool| as_tool.get("agent").and_then(Value::as_str))
                .collect()
        })
}

fn check_composed_agent(
    fields: &Fields,
    host: &Host,
    agents: &FileAgents,
) -> Result<(), CoreError> {
    let has_as_tools = check_as_tools(fields, agents)?;
    let handoffs = check_bound_names(
        fields,
        HANDOFFS,
        |name| agents.contains(name),
        UNKNOWN_AGENT,
    )?;
    let has_memory = check_memory(fields, host)?;
    TreeCaps::parse(fields, JOURNAL_V2)?;
    check_agent(
        fields,
        host,
        has_as_tools || !handoffs.is_empty() || has_memory,
    )
}

fn check_agent(fields: &Fields, host: &Host, has_composed_tools: bool) -> Result<(), CoreError> {
    let model = fields.non_empty_string("model")?;
    fields.optional_string("instructions")?;
    let tools = check_bound_names(
        fields,
        "tools",
        |name| host.tools.contains(name),
        MISSING_TOOL,
    )?;
    check_bound_names(
        fields,
        "mcp_servers",
        |name| host.mcp_servers.contains(name),
        MISSING_SERVER,
    )?;
    if let Some(permissions) = fields.optional("permissions") {
        parse_permissions(permissions, &fields.path.key("permissions"))?;
    }
    let has_tools = has_composed_tools || !tools.is_empty();
    parse_runtime(&runtime_section(fields), fields.path, model, has_tools)?;
    Ok(())
}

fn check_as_tools(fields: &Fields, agents: &FileAgents) -> Result<bool, CoreError> {
    if fields.optional(AS_TOOLS).is_none() {
        return Ok(false);
    }
    let path = fields.path.key(AS_TOOLS);
    let as_tools = fields.array(AS_TOOLS)?;
    for (index, as_tool) in as_tools.iter().enumerate() {
        let as_tool_path = path.index(index);
        let as_tool = Fields::of(as_tool, &as_tool_path)?;
        as_tool.reject_unknown(&AS_TOOL_KEYS)?;
        if !agents.contains(as_tool.string("agent")?) {
            return Err(invalid_input(&as_tool_path.key("agent"), UNKNOWN_AGENT));
        }
        if as_tool.optional("name").is_some() {
            as_tool.token("name", &TOOL_NAME_TOKEN)?;
        }
        as_tool.string("description")?;
        if as_tool.optional("parameters").is_some() {
            check_schema(
                as_tool.object("parameters")?,
                &as_tool_path.key("parameters"),
            )?;
        }
    }
    Ok(!as_tools.is_empty())
}

fn check_memory(fields: &Fields, host: &Host) -> Result<bool, CoreError> {
    let Some(value) = fields.optional(MEMORY) else {
        return Ok(false);
    };
    let path = fields.path.key(MEMORY);
    let binding = Fields::of(value, &path)?;
    binding.reject_unknown(&MEMORY_KEYS)?;
    if !host.memories.contains(binding.string("name")?) {
        return Err(invalid_input(&path.key("name"), MISSING_MEMORY));
    }
    if binding.optional("namespace").is_some() {
        binding.token("namespace", &memory::NAMESPACE_TOKEN)?;
    }
    Ok(true)
}

fn check_workflow(
    name: &str,
    workflow: &Value,
    path: &Path,
    host: &Host,
    agents: &FileAgents,
    chains: &BTreeMap<&str, usize>,
) -> Result<(), CoreError> {
    let fields = Fields::of(workflow, path)?;
    if fields.optional(WORKFLOW_NAME).is_some() {
        return Err(CoreError {
            kind: ErrorKind::InvalidWorkflow,
            ..invalid_input(&path.key(WORKFLOW_NAME), UNKNOWN_FIELD)
        });
    }
    let servers = check_bound_names(
        &fields,
        WORKFLOW_MCP_SERVERS,
        |server| host.mcp_servers.contains(server),
        MISSING_SERVER,
    )?;
    let mut definition = workflow.clone();
    if let Some(members) = definition.as_object_mut() {
        members.remove(WORKFLOW_MCP_SERVERS);
        members.insert(WORKFLOW_NAME.to_owned(), Value::from(name));
    }
    let is_tool = |tool: &str| {
        host.tools.contains(tool)
            || (TOOL_NAME_TOKEN.accepts(tool)
                && mcp::exposed_server(tool).is_some_and(|server| servers.contains(&server)))
    };
    let names = KnownNames {
        agent: &|agent| agents.contains(agent),
        tool: &is_tool,
    };
    parse_workflow_naming(&definition, path, &names)?
        .step_agents()
        .into_iter()
        .try_for_each(|agent| agents.check_step_depth(chains, agent))
}

fn check_schema_version(fields: &Fields) -> Result<u64, CoreError> {
    let version = fields.u64(SCHEMA_VERSION)?;
    if SCHEMA_VERSIONS.contains(&version) {
        return Ok(version);
    }
    let supported: Vec<String> = SCHEMA_VERSIONS.iter().map(u64::to_string).collect();
    Err(invalid_input(
        &fields.path.key(SCHEMA_VERSION),
        &format!("unsupported version; supported: {}", supported.join(", ")),
    ))
}

fn check_bound_names<'a>(
    fields: &Fields<'a>,
    key: &'static str,
    is_known: impl Fn(&str) -> bool,
    missing: &str,
) -> Result<Vec<&'a str>, CoreError> {
    if fields.optional(key).is_none() {
        return Ok(Vec::new());
    }
    let path = fields.path.key(key);
    let names = fields
        .array(key)?
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let name_path = path.index(index);
            let name = name
                .as_str()
                .ok_or_else(|| invalid_input(&name_path, "must be a string"))?;
            if is_known(name) {
                Ok(name)
            } else {
                Err(invalid_input(&name_path, missing))
            }
        })
        .collect::<Result<Vec<&str>, CoreError>>()?;
    if let Some(index) = first_duplicate(names.iter().copied().enumerate()) {
        return Err(invalid_input(&path.index(index), "duplicate name"));
    }
    Ok(names)
}

fn runtime_section(fields: &Fields) -> Value {
    let members: Map<String, Value> = RUNTIME_KEYS
        .into_iter()
        .filter_map(|key| {
            fields
                .optional(key)
                .map(|value| (key.to_owned(), value.clone()))
        })
        .collect();
    Value::Object(members)
}

pub fn parse_json(text: &str) -> Result<Value, CoreError> {
    let root = Path::Root;
    let mut deserializer = serde_json::Deserializer::from_str(text);
    let document = JsonNode {
        path: &root,
        depth: 0,
    }
    .deserialize(&mut deserializer)
    .map_err(json_error)?;
    deserializer.end().map_err(json_error)?;
    Ok(document)
}

fn json_error(error: serde_json::Error) -> CoreError {
    let message = match error.classify() {
        Category::Data => error.to_string(),
        Category::Io | Category::Syntax | Category::Eof => format!("{}: {error}", Path::Root),
    };
    CoreError {
        kind: ErrorKind::InvalidInput,
        message,
        seq: None,
    }
}

struct JsonNode<'p> {
    path: &'p Path<'p>,
    depth: usize,
}

impl JsonNode<'_> {
    fn nested_depth<E: de::Error>(&self) -> Result<usize, E> {
        let depth = self.depth + 1;
        check_depth(depth, self.path).map_err(|error| E::custom(error.message))?;
        Ok(depth)
    }
}

impl<'de> DeserializeSeed<'de> for JsonNode<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for JsonNode<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E>(self, flag: bool) -> Result<Value, E> {
        Ok(Value::Bool(flag))
    }

    fn visit_i64<E>(self, number: i64) -> Result<Value, E> {
        Ok(Value::from(number))
    }

    fn visit_u64<E>(self, number: u64) -> Result<Value, E> {
        Ok(Value::from(number))
    }

    fn visit_f64<E>(self, number: f64) -> Result<Value, E> {
        Ok(Value::from(number))
    }

    fn visit_str<E>(self, text: &str) -> Result<Value, E> {
        Ok(Value::String(text.to_owned()))
    }

    fn visit_string<E>(self, text: String) -> Result<Value, E> {
        Ok(Value::String(text))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Value, A::Error> {
        let depth = self.nested_depth()?;
        let mut values = Vec::new();
        while let Some(value) = items.next_element_seed(JsonNode {
            path: &self.path.index(values.len()),
            depth,
        })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Value, A::Error> {
        let depth = self.nested_depth()?;
        let mut members = Map::new();
        while let Some(key) = entries.next_key::<String>()? {
            let path = self.path.key(&key);
            if members.contains_key(&key) {
                let error = invalid_input(&path, DUPLICATE_KEY);
                return Err(de::Error::custom(error.message));
            }
            let value = entries.next_value_seed(JsonNode { path: &path, depth })?;
            members.insert(key, value);
        }
        Ok(Value::Object(members))
    }
}
