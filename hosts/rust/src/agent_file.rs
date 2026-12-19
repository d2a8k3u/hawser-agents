use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde_json::{Map, Value, json};

use crate::driver::{DriveError, core_error, text};
use crate::scenario::AgentFile;

const AGENT_KEYS: [&str; 8] = [
    "instructions",
    "mcp_servers",
    "model",
    "name",
    "permissions",
    AS_TOOLS,
    HANDOFFS,
    MEMORY,
];
const RUNTIME_KEYS: [&str; 5] = ["budgets", "fallback", "models", "retry", "trim_margin_pct"];
const SYSTEM_KEYS: [&str; 5] = [AGENT, AGENTS, MCP_SERVERS, TOOLS, WORKFLOW];
const SDK_DEFAULT_INSTRUCTIONS: &str = "";
const SDK_DEFAULT_MEMORY_NAMESPACE: &str = "default";
const AGENT: &str = "agent";
const AGENTS: &str = "agents";
const AS_TOOLS: &str = "as_tools";
const HANDOFFS: &str = "handoffs";
const MCP_SERVERS: &str = "mcp_servers";
const MEMORY: &str = "memory";
const TOOLS: &str = "tools";
const WORKFLOW: &str = "workflow";
const WORKFLOWS: &str = "workflows";

type FileAgents<'f> = BTreeMap<&'f str, Map<String, Value>>;

pub(crate) fn agent_from_file(host_agent: &Value, file: &AgentFile) -> Result<Value, DriveError> {
    let catalog = Catalog::of_host_agent(host_agent)?;
    let loaded = load(file, &catalog)?;
    agent_doc(&catalog, &loaded)
}

pub(crate) fn start_from_file(code_start: &Value, file: &AgentFile) -> Result<Value, DriveError> {
    let catalog = Catalog::of_system(code_start)?;
    let loaded = load(file, &catalog)?;
    let mut start = code_start
        .as_object()
        .ok_or_else(|| DriveError::Scenario("start must be an object".to_owned()))?
        .clone();
    for key in SYSTEM_KEYS {
        start.remove(key);
    }
    let system = match &file.workflow {
        None => agent_system(&catalog, &loaded)?,
        Some(name) => workflow_system(&catalog, &loaded, name)?,
    };
    start.extend(system);
    Ok(Value::Object(start))
}

fn agent_system(
    catalog: &Catalog,
    loaded: &Map<String, Value>,
) -> Result<Map<String, Value>, DriveError> {
    if !loaded.contains_key("name") {
        return Err(DriveError::Scenario(
            "agent_file defines no root agent".to_owned(),
        ));
    }
    let mut system = Map::new();
    system.insert(AGENT.to_owned(), agent_doc(catalog, loaded)?);
    let agents = file_agents(loaded)?;
    insert_agents(&mut system, catalog, reachable(&agents, edges(loaded)?)?)?;
    Ok(system)
}

fn workflow_system(
    catalog: &Catalog,
    loaded: &Map<String, Value>,
    name: &str,
) -> Result<Map<String, Value>, DriveError> {
    let defined = loaded
        .get(WORKFLOWS)
        .and_then(|workflows| workflows.get(name))
        .ok_or_else(|| DriveError::Scenario(format!("agent_file defines no workflow {name}")))?;
    let workflow = defined
        .as_object()
        .ok_or_else(|| DriveError::Output(format!("workflows.{name} must be an object")))?;
    let mut named = StepNames::default();
    named.walk(array_of(defined, "steps")?)?;
    let servers = names(workflow, MCP_SERVERS)?;
    let host_tools = catalog.host_tool_names()?;
    let mut tools: Vec<Value> = Vec::new();
    for tool in named
        .tools
        .iter()
        .filter(|tool| host_tools.contains(&tool.as_str()))
    {
        if !tools.iter().any(|listed| listed["name"] == tool.as_str()) {
            tools.push(catalog.host_tool(tool)?.clone());
        }
    }
    tools.extend(catalog.mcp_tools(&servers).cloned());
    let mut definition = workflow.clone();
    definition.remove(MCP_SERVERS);
    definition.insert("name".to_owned(), json!(name));
    let mut system = Map::new();
    system.insert(WORKFLOW.to_owned(), Value::Object(definition));
    system.insert(TOOLS.to_owned(), Value::Array(tools));
    if !servers.is_empty() {
        system.insert(MCP_SERVERS.to_owned(), json!(servers));
    }
    let agents = file_agents(loaded)?;
    insert_agents(&mut system, catalog, reachable(&agents, named.agents)?)?;
    Ok(system)
}

fn insert_agents(
    system: &mut Map<String, Value>,
    catalog: &Catalog,
    reached: Vec<&Map<String, Value>>,
) -> Result<(), DriveError> {
    if reached.is_empty() {
        return Ok(());
    }
    let mut agents = Map::new();
    for entry in reached {
        let name = entry.get("name").and_then(Value::as_str).ok_or_else(|| {
            DriveError::Output("agent_file agent name must be a string".to_owned())
        })?;
        agents.insert(name.to_owned(), agent_doc(catalog, entry)?);
    }
    system.insert(AGENTS.to_owned(), Value::Object(agents));
    Ok(())
}

fn load(file: &AgentFile, catalog: &Catalog) -> Result<Map<String, Value>, DriveError> {
    let input = json!({
        "type": "load_agent_file",
        "format": file.format,
        "text": file.text,
        "tools": catalog.host_tool_names()?,
        "mcp_servers": catalog.mcp_servers,
        "memories": catalog.memories,
    });
    let input = serde_json::to_vec(&input).expect("a JSON value always encodes");
    let doc: Value = serde_json::from_str(&hawser_agents_core::call_json(&input))
        .map_err(|error| DriveError::Output(format!("unparseable call doc: {error}")))?;
    if let Some(error) = doc.get("error") {
        return Err(core_error(error)?);
    }
    doc["ok"]["agent_file"]
        .as_object()
        .cloned()
        .ok_or_else(|| DriveError::Output("ok.agent_file must be an object".to_owned()))
}

fn file_agents(loaded: &Map<String, Value>) -> Result<FileAgents<'_>, DriveError> {
    let mut agents = FileAgents::new();
    if let Some(root) = loaded.get("name").and_then(Value::as_str) {
        agents.insert(root, loaded.clone());
    }
    let Some(entries) = loaded.get(AGENTS) else {
        return Ok(agents);
    };
    let entries = entries
        .as_object()
        .ok_or_else(|| DriveError::Output("agent_file.agents must be an object".to_owned()))?;
    for (name, entry) in entries {
        let mut entry = entry.as_object().cloned().ok_or_else(|| {
            DriveError::Output(format!("agent_file.agents.{name} must be an object"))
        })?;
        entry.insert("name".to_owned(), json!(name));
        agents.insert(name, entry);
    }
    Ok(agents)
}

fn edges(entry: &Map<String, Value>) -> Result<Vec<String>, DriveError> {
    let mut targets = Vec::new();
    if let Some(as_tools) = entry.get(AS_TOOLS) {
        for as_tool in as_tools
            .as_array()
            .ok_or_else(|| DriveError::Output("as_tools must be an array".to_owned()))?
        {
            targets.push(text(as_tool, AGENT)?.to_owned());
        }
    }
    targets.extend(names(entry, HANDOFFS)?.into_iter().map(str::to_owned));
    Ok(targets)
}

fn reachable<'a>(
    agents: &'a FileAgents<'_>,
    from: Vec<String>,
) -> Result<Vec<&'a Map<String, Value>>, DriveError> {
    let mut queue: VecDeque<String> = from.into();
    let mut seen = BTreeSet::new();
    let mut reached = Vec::new();
    while let Some(name) = queue.pop_front() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let entry = agents
            .get(name.as_str())
            .ok_or_else(|| DriveError::Output(format!("agent_file defines no agent {name}")))?;
        queue.extend(edges(entry)?);
        reached.push(entry);
    }
    Ok(reached)
}

#[derive(Default)]
struct StepNames {
    tools: Vec<String>,
    agents: Vec<String>,
}

impl StepNames {
    fn walk(&mut self, steps: &[Value]) -> Result<(), DriveError> {
        for step in steps {
            match text(step, "kind")? {
                "tool" => self.tools.push(text(step, "tool")?.to_owned()),
                "agent" => self.agents.push(text(step, AGENT)?.to_owned()),
                "parallel" => self.walk(array_of(step, "steps")?)?,
                "for_each" => self.walk(std::slice::from_ref(&step["step"]))?,
                "branch" => {
                    for case in array_of(step, "cases")? {
                        self.walk(array_of(case, "steps")?)?;
                    }
                    if step.get("default").is_some() {
                        self.walk(array_of(step, "default")?)?;
                    }
                }
                other => return Err(DriveError::Output(format!("unknown step kind {other}"))),
            }
        }
        Ok(())
    }
}

fn agent_doc(catalog: &Catalog, entry: &Map<String, Value>) -> Result<Value, DriveError> {
    let mut agent: Map<String, Value> = AGENT_KEYS
        .iter()
        .filter_map(|&key| Some((key.to_owned(), entry.get(key)?.clone())))
        .collect();
    agent
        .entry("instructions")
        .or_insert_with(|| json!(SDK_DEFAULT_INSTRUCTIONS));
    let runtime: Map<String, Value> = RUNTIME_KEYS
        .iter()
        .filter_map(|&key| Some((key.to_owned(), entry.get(key)?.clone())))
        .collect();
    agent.insert("runtime".to_owned(), Value::Object(runtime));
    agent.insert(TOOLS.to_owned(), Value::Array(catalog.bound_tools(entry)?));
    if let Some(as_tools) = agent.get_mut(AS_TOOLS) {
        for as_tool in as_tools
            .as_array_mut()
            .ok_or_else(|| DriveError::Output("as_tools must be an array".to_owned()))?
        {
            with_as_tool_defaults(as_tool)?;
        }
    }
    if let Some(memory) = agent.get_mut(MEMORY) {
        memory
            .as_object_mut()
            .ok_or_else(|| DriveError::Output("memory must be an object".to_owned()))?
            .entry("namespace")
            .or_insert_with(|| json!(SDK_DEFAULT_MEMORY_NAMESPACE));
    }
    Ok(Value::Object(agent))
}

fn with_as_tool_defaults(as_tool: &mut Value) -> Result<(), DriveError> {
    let agent = text(as_tool, AGENT)?.to_owned();
    let fields = as_tool
        .as_object_mut()
        .ok_or_else(|| DriveError::Output("as_tools[] must be an object".to_owned()))?;
    fields.entry("name").or_insert_with(|| json!(agent));
    fields
        .entry("parameters")
        .or_insert_with(sdk_default_as_tool_parameters);
    Ok(())
}

fn sdk_default_as_tool_parameters() -> Value {
    json!({
        "type": "object",
        "properties": {"input": {"type": "string"}},
        "required": ["input"],
        "additionalProperties": false,
    })
}

struct Catalog {
    tools: Vec<Value>,
    mcp_servers: Vec<String>,
    memories: Vec<String>,
}

impl Catalog {
    fn empty() -> Catalog {
        Catalog {
            tools: Vec::new(),
            mcp_servers: Vec::new(),
            memories: Vec::new(),
        }
    }

    fn of_host_agent(host_agent: &Value) -> Result<Catalog, DriveError> {
        let mut catalog = Catalog::empty();
        catalog.add_tools(&host_agent[TOOLS])?;
        catalog.add_servers(host_agent)?;
        Ok(catalog)
    }

    fn of_system(start: &Value) -> Result<Catalog, DriveError> {
        let mut catalog = Catalog::empty();
        let mut members: Vec<&Value> = start.get(AGENT).into_iter().collect();
        if let Some(agents) = start.get(AGENTS) {
            members.extend(
                agents
                    .as_object()
                    .ok_or_else(|| {
                        DriveError::Scenario("start.agents must be an object".to_owned())
                    })?
                    .values(),
            );
        }
        for agent in members {
            catalog.add_tools(&agent[TOOLS])?;
            catalog.add_servers(agent)?;
            if let Some(memory) = agent.get(MEMORY) {
                catalog.add_memory(text(memory, "name")?);
            }
        }
        if let Some(tools) = start.get(TOOLS) {
            catalog.add_tools(tools)?;
        }
        catalog.add_servers(start)?;
        Ok(catalog)
    }

    fn add_tools(&mut self, tools: &Value) -> Result<(), DriveError> {
        let tools = tools
            .as_array()
            .ok_or_else(|| DriveError::Scenario("start tools must be an array".to_owned()))?;
        for tool in tools {
            if !self.tools.iter().any(|known| same_tool(known, tool)) {
                self.tools.push(tool.clone());
            }
        }
        Ok(())
    }

    fn add_servers(&mut self, owner: &Value) -> Result<(), DriveError> {
        let Some(servers) = owner.get(MCP_SERVERS) else {
            return Ok(());
        };
        for server in string_array(servers, MCP_SERVERS)? {
            if !self.mcp_servers.iter().any(|known| known == server) {
                self.mcp_servers.push(server.to_owned());
            }
        }
        Ok(())
    }

    fn add_memory(&mut self, name: &str) {
        if !self.memories.iter().any(|known| known == name) {
            self.memories.push(name.to_owned());
        }
    }

    fn host_tool_names(&self) -> Result<Vec<&str>, DriveError> {
        self.tools
            .iter()
            .filter(|tool| tool.get("mcp").is_none())
            .map(|tool| {
                tool["name"].as_str().ok_or_else(|| {
                    DriveError::Scenario("start tools[].name must be a string".to_owned())
                })
            })
            .collect()
    }

    fn host_tool(&self, name: &str) -> Result<&Value, DriveError> {
        self.tools
            .iter()
            .find(|tool| tool.get("mcp").is_none() && tool["name"] == name)
            .ok_or_else(|| DriveError::Scenario(format!("start tools have no {name}")))
    }

    fn mcp_tools<'c>(&'c self, servers: &'c [&str]) -> impl Iterator<Item = &'c Value> {
        self.tools.iter().filter(|tool| {
            tool["mcp"]["server"]
                .as_str()
                .is_some_and(|server| servers.contains(&server))
        })
    }

    fn bound_tools(&self, entry: &Map<String, Value>) -> Result<Vec<Value>, DriveError> {
        let mut tools = names(entry, TOOLS)?
            .into_iter()
            .map(|name| self.host_tool(name).cloned())
            .collect::<Result<Vec<_>, _>>()?;
        let servers = names(entry, MCP_SERVERS)?;
        tools.extend(self.mcp_tools(&servers).cloned());
        Ok(tools)
    }
}

fn same_tool(known: &Value, tool: &Value) -> bool {
    match (known.get("mcp"), tool.get("mcp")) {
        (Some(known), Some(tool)) => known == tool,
        (None, None) => known["name"] == tool["name"],
        _ => false,
    }
}

fn names<'f>(entry: &'f Map<String, Value>, key: &str) -> Result<Vec<&'f str>, DriveError> {
    entry
        .get(key)
        .map_or(Ok(Vec::new()), |names| string_array(names, key))
}

fn string_array<'v>(value: &'v Value, key: &str) -> Result<Vec<&'v str>, DriveError> {
    value
        .as_array()
        .ok_or_else(|| DriveError::Output(format!("{key} must be an array")))?
        .iter()
        .map(|name| {
            name.as_str()
                .ok_or_else(|| DriveError::Output(format!("{key} must hold strings")))
        })
        .collect()
}

fn array_of<'v>(value: &'v Value, key: &str) -> Result<&'v [Value], DriveError> {
    value[key]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| DriveError::Output(format!("{key} must be an array")))
}
