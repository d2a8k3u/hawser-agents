use serde_json::{Value, json};

use crate::canonical::{self, Canonical};
use crate::mcp::{self, HeaderPlan};
use crate::memory;
use crate::permissions::{self, Permissions, Permit, RuleId};
use crate::protocol::{MemoryOp, Path, Route, ToolSpec};
use crate::runtime::check_payload_depth;
use crate::schema::{Schema, check_args, check_external, check_schema};

pub(crate) const INVALID_TOOL_ARGUMENTS: &str = "Invalid tool arguments";
const ARGUMENTS_NOT_AN_OBJECT: &str = "expected a JSON object";

pub(crate) struct ToolCheck {
    schema: Schema,
    route: RouteCheck,
}

enum RouteCheck {
    Plain,
    Mcp(McpRoute),
    Memory(MemoryOp),
}

struct McpRoute {
    server: String,
    tool: String,
    plan: HeaderPlan,
    at_most_once: bool,
}

pub(crate) enum Verdict {
    Reject(String),
    Deny { rule: Option<RuleId> },
    Run { requires_approval: bool },
}

pub(crate) fn tool_verdict(
    granted: Option<&Permissions>,
    spec: &ToolSpec,
    check: Option<&ToolCheck>,
    arguments: &Value,
) -> Verdict {
    if !arguments.is_object() {
        return Verdict::Reject(format!(
            "{INVALID_TOOL_ARGUMENTS}: {ARGUMENTS_NOT_AN_OBJECT}"
        ));
    }
    if let Permit::Denied { rule } = permissions::permit(granted, spec, arguments) {
        return Verdict::Deny { rule };
    }
    if let Some(check) = check
        && let Err(problem) = check.check_arguments(arguments)
    {
        return Verdict::Reject(format!("{INVALID_TOOL_ARGUMENTS}: {problem}"));
    }
    Verdict::Run {
        requires_approval: spec.requires_approval,
    }
}

impl ToolCheck {
    fn check_arguments(&self, arguments: &Value) -> Result<(), String> {
        let root = Path::Root;
        let arguments_path = root.key("arguments");
        check_payload_depth(arguments, &arguments_path).map_err(|error| error.message)?;
        check_args(&self.schema, arguments)?;
        match &self.route {
            RouteCheck::Plain => Ok(()),
            RouteCheck::Mcp(route) => mcp::headers(&route.plan, &route.tool, arguments).map(drop),
            RouteCheck::Memory(MemoryOp::Write) => {
                memory::check_items(&arguments["items"], &arguments_path.key("items"))
                    .map_err(|error| error.message)
            }
            RouteCheck::Memory(MemoryOp::Search) => {
                memory::check_query(arguments, &arguments_path).map_err(|error| error.message)
            }
        }
    }

    pub(crate) fn mcp_json(&self, arguments: &Canonical) -> Option<Canonical> {
        let RouteCheck::Mcp(route) = &self.route else {
            return None;
        };
        let headers = mcp::header_object(&route.plan, &route.tool, &arguments.to_value())
            .unwrap_or_else(|problem| panic!("verdict checked the header values: {problem}"));
        let mut members = json!({
            "headers": headers,
            "server": route.server,
            "tool": route.tool,
        });
        if route.at_most_once {
            members["at_most_once"] = json!(true);
        }
        Some(canonical::encode(&members))
    }

    pub(crate) fn of(spec: &ToolSpec) -> ToolCheck {
        let parameters = spec.parameters.to_value();
        match &spec.route {
            Route::Mcp(mcp) => {
                let (schema, plan) = mcp::check_parameters(&parameters, &Path::Root)
                    .unwrap_or_else(|error| {
                        panic!("MCP tool parameters passed check_parameters at start: {error:?}")
                    });
                ToolCheck {
                    schema,
                    route: RouteCheck::Mcp(McpRoute {
                        server: mcp.server.clone(),
                        tool: mcp.tool.clone(),
                        plan,
                        at_most_once: spec.at_most_once,
                    }),
                }
            }
            Route::Memory { op } => ToolCheck {
                schema: check_external(&parameters, &Path::Root).unwrap_or_else(|error| {
                    panic!("memory tool parameters are a valid schema: {error:?}")
                }),
                route: RouteCheck::Memory(*op),
            },
            Route::Host | Route::Child { .. } => ToolCheck {
                schema: check_schema(&parameters, &Path::Root).unwrap_or_else(|error| {
                    panic!("tool parameters passed check_schema at start: {error:?}")
                }),
                route: RouteCheck::Plain,
            },
        }
    }
}
