use std::fmt;

use serde_json::Value;

use crate::protocol::{
    CoreError, Fields, MCP_SERVER_NAME_TOKEN, Path, Route, TOOL_NAME_TOKEN, ToolSpec, invalid_input,
};
use crate::runtime::check_payload_depth;
use crate::schema::{Schema, check_args, check_schema};

pub const MAX_RULES: usize = 256;
const SERVER_WILDCARD_SUFFIX: &str = "/*";
const TARGET_RULE: &str = "must be a tool name or {server}/*";
const DENY_NAMES_NO_TOOL: &str = "must name a tool of the agent";
const DENY_NAMES_NO_SERVER: &str = "must name an agent.mcp_servers entry";

#[derive(Debug, PartialEq, Eq)]
pub struct Permissions {
    pub allow: Vec<Rule>,
    pub deny: Vec<Rule>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Rule {
    pub target: Target,
    pub args: Option<Schema>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Target {
    Tool(String),
    Server(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum List {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleId {
    pub list: List,
    pub index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permit {
    Granted,
    Denied { rule: Option<RuleId> },
}

impl List {
    fn wire_name(self) -> &'static str {
        match self {
            List::Allow => "allow",
            List::Deny => "deny",
        }
    }
}

impl fmt::Display for RuleId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}[{}]", self.list.wire_name(), self.index)
    }
}

impl Target {
    fn names(&self, tool: &ToolSpec) -> bool {
        match self {
            Target::Tool(name) => tool.name == *name,
            Target::Server(server) => match &tool.route {
                Route::Mcp(mcp) => mcp.server == *server,
                Route::Host | Route::Child { .. } | Route::Memory { .. } => false,
            },
        }
    }
}

impl Rule {
    fn matches(&self, tool: &ToolSpec, arguments: &Value) -> bool {
        self.target.names(tool)
            && self
                .args
                .as_ref()
                .is_none_or(|args| check_args(args, arguments).is_ok())
    }

    fn shadows(&self, tool: &ToolSpec) -> bool {
        self.args.is_none() && self.target.names(tool)
    }
}

pub fn parse_permissions(value: &Value, path: &Path) -> Result<Permissions, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&[List::Allow.wire_name(), List::Deny.wire_name()])?;
    Ok(Permissions {
        allow: parse_rules(&fields, List::Allow)?,
        deny: parse_rules(&fields, List::Deny)?,
    })
}

fn parse_rules(fields: &Fields, list: List) -> Result<Vec<Rule>, CoreError> {
    let key = list.wire_name();
    let path = fields.path.key(key);
    let rules = fields.array(key)?;
    if rules.len() > MAX_RULES {
        return Err(invalid_input(
            &path,
            &format!("must hold at most {MAX_RULES} rules"),
        ));
    }
    rules
        .iter()
        .enumerate()
        .map(|(index, rule)| parse_rule(rule, &path.index(index)))
        .collect()
}

fn parse_rule(value: &Value, path: &Path) -> Result<Rule, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["args", "tool"])?;
    let target = parse_target(fields.string("tool")?)
        .ok_or_else(|| invalid_input(&path.key("tool"), TARGET_RULE))?;
    let args = fields
        .optional("args")
        .map(|args| {
            let args_path = path.key("args");
            check_payload_depth(args, &args_path)?;
            check_schema(args, &args_path)
        })
        .transpose()?;
    Ok(Rule { target, args })
}

fn parse_target(text: &str) -> Option<Target> {
    match text.strip_suffix(SERVER_WILDCARD_SUFFIX) {
        Some(server) => MCP_SERVER_NAME_TOKEN
            .accepts(server)
            .then(|| Target::Server(server.to_owned())),
        None => TOOL_NAME_TOKEN
            .accepts(text)
            .then(|| Target::Tool(text.to_owned())),
    }
}

pub fn permit(permissions: Option<&Permissions>, tool: &ToolSpec, arguments: &Value) -> Permit {
    let Some(permissions) = permissions else {
        return match tool.route {
            Route::Host => Permit::Granted,
            Route::Mcp(_) | Route::Child { .. } | Route::Memory { .. } => {
                Permit::Denied { rule: None }
            }
        };
    };
    let denying = permissions
        .deny
        .iter()
        .position(|rule| rule.matches(tool, arguments));
    if let Some(index) = denying {
        return Permit::Denied {
            rule: Some(RuleId {
                list: List::Deny,
                index,
            }),
        };
    }
    if permissions
        .allow
        .iter()
        .any(|rule| rule.matches(tool, arguments))
    {
        Permit::Granted
    } else {
        Permit::Denied { rule: None }
    }
}

pub fn offered(permissions: Option<&Permissions>, tool: &ToolSpec) -> bool {
    let Some(permissions) = permissions else {
        return matches!(tool.route, Route::Host);
    };
    let shadowed = permissions.deny.iter().any(|rule| rule.shadows(tool));
    !shadowed && permissions.allow.iter().any(|rule| rule.target.names(tool))
}

pub fn check_deny_targets(
    permissions: &Permissions,
    tools: &[ToolSpec],
    servers: &[String],
    path: &Path,
) -> Result<(), CoreError> {
    check_deny_rules(permissions, path, |target| {
        missing_target(target, tools, servers)
    })
}

pub(crate) fn check_deny_rules(
    permissions: &Permissions,
    path: &Path,
    missing: impl Fn(&Target) -> Option<&'static str>,
) -> Result<(), CoreError> {
    let deny = path.key(List::Deny.wire_name());
    for (index, rule) in permissions.deny.iter().enumerate() {
        if let Some(problem) = missing(&rule.target) {
            return Err(invalid_input(&deny.index(index).key("tool"), problem));
        }
    }
    Ok(())
}

fn missing_target(target: &Target, tools: &[ToolSpec], servers: &[String]) -> Option<&'static str> {
    let exists = match target {
        Target::Tool(name) => tools.iter().any(|tool| tool.name == *name),
        Target::Server(server) => servers.contains(server),
    };
    match (exists, target) {
        (true, _) => None,
        (false, Target::Tool(_)) => Some(DENY_NAMES_NO_TOOL),
        (false, Target::Server(_)) => Some(DENY_NAMES_NO_SERVER),
    }
}
