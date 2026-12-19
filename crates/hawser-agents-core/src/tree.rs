use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::canonical::{self, Canonical};
use crate::policy::{StopReason, Used};
use crate::protocol::{
    self, Agent, ChildStatus, CoreError, ErrorKind, Fields, JOURNAL_V2, Mode, Path,
    PendingApproval, RUN_ID_TOKEN, invalid_input,
};
use crate::runtime::Budgets;

pub const MAX_DEPTH: u8 = 5;
pub const MAX_HOPS: u8 = 8;
pub const MAX_CHILDREN_IN_FLIGHT: u8 = 16;
pub(crate) const MAX_CHILDREN_KEY: &str = "max_children";
pub(crate) const MAX_HOPS_KEY: &str = "max_hops";
pub const STEP_CHILD_DEPTH: u8 = 1;
pub const CHILD_RUN_ID_PREFIX: &str = "c-";
const CHILD_INPUT_KEY: &str = "input";
const FNV1A_128_OFFSET_BASIS: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
const FNV1A_128_PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreeCaps {
    pub max_children: u8,
    pub max_hops: u8,
}

impl TreeCaps {
    pub const FIXED: TreeCaps = TreeCaps {
        max_children: MAX_CHILDREN_IN_FLIGHT,
        max_hops: MAX_HOPS,
    };

    pub(crate) fn parse(fields: &Fields, version: u64) -> Result<TreeCaps, CoreError> {
        Ok(TreeCaps {
            max_children: lowered_cap(fields, version, MAX_CHILDREN_KEY, MAX_CHILDREN_IN_FLIGHT)?,
            max_hops: lowered_cap(fields, version, MAX_HOPS_KEY, MAX_HOPS)?,
        })
    }
}

fn lowered_cap(
    fields: &Fields,
    version: u64,
    key: &'static str,
    fixed: u8,
) -> Result<u8, CoreError> {
    let Some(value) = fields.optional_v2(version, key)? else {
        return Ok(fixed);
    };
    value
        .as_u64()
        .and_then(|cap| u8::try_from(cap).ok())
        .filter(|cap| (1..=fixed).contains(cap))
        .ok_or_else(|| invalid_input(&fields.path.key(key), &format!("must be 1 to {fixed}")))
}

#[derive(Debug, PartialEq, Eq)]
pub struct Lineage {
    pub parent: String,
    pub effect: u64,
    pub depth: u8,
    pub hops: u8,
    pub budget: Allotment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Allotment {
    pub model_calls: u64,
    pub steps: u64,
    pub tool_calls_per_tool: u64,
    pub tokens: Option<u64>,
}

pub fn fnv1a_128(bytes: &[u8]) -> u128 {
    bytes.iter().fold(FNV1A_128_OFFSET_BASIS, |hash, &byte| {
        (hash ^ u128::from(byte)).wrapping_mul(FNV1A_128_PRIME)
    })
}

pub fn child_run_id(parent: &str, effect: u64) -> String {
    let key = [parent.as_bytes(), &[0], effect.to_string().as_bytes()].concat();
    format!("{CHILD_RUN_ID_PREFIX}{:032x}", fnv1a_128(&key))
}

pub struct Member {
    pub definition: Canonical,
    pub budgets: Budgets,
    pub reaches: Vec<String>,
}

pub type Members = BTreeMap<String, Member>;

pub fn members(
    agents: &BTreeMap<String, Agent>,
    budgets: &BTreeMap<String, Budgets>,
    journaled: &Canonical,
) -> Members {
    let Value::Object(definitions) = journaled.to_value() else {
        panic!("the journaled agents are a JSON object");
    };
    definitions
        .iter()
        .map(|(name, definition)| {
            let agent = &agents[name];
            let reaches = agent
                .as_tools
                .iter()
                .map(|as_tool| as_tool.agent.clone())
                .chain(agent.handoffs.iter().cloned())
                .collect();
            let member = Member {
                definition: canonical::encode(definition),
                budgets: budgets[name],
                reaches,
            };
            (name.clone(), member)
        })
        .collect()
}

pub struct ChildStart<'a> {
    pub parent: &'a str,
    pub tenant: Option<&'a str>,
    pub memory_namespace: Option<&'a str>,
    pub effect: u64,
    pub depth: u8,
    pub hops: u8,
    pub agent: &'a str,
    pub input: &'a str,
    pub seed: Option<&'a Canonical>,
    pub allotment: Allotment,
}

pub fn child_start(members: &Members, child: &ChildStart) -> Canonical {
    let lineage = Lineage {
        parent: child.parent.to_owned(),
        effect: child.effect,
        depth: child.depth,
        hops: child.hops,
        budget: child.allotment,
    };
    let agents: Vec<(&str, &str)> = reachable(members, child.agent)
        .into_iter()
        .map(|name| (name, members[name].definition.as_str()))
        .collect();
    let memory_namespace = child.memory_namespace.map(canonical::string);
    let tenant = child.tenant.map(canonical::string);
    let run_id = canonical::string(&child_run_id(child.parent, child.effect));
    canonical::sparse_object(&[
        ("agent", Some(members[child.agent].definition.as_str())),
        ("agents", Some(canonical::object(&agents).as_str())),
        ("input", Some(canonical::string(child.input).as_str())),
        (
            "lineage",
            Some(canonical::encode(&lineage.to_value()).as_str()),
        ),
        (
            "memory_namespace",
            memory_namespace.as_ref().map(Canonical::as_str),
        ),
        ("run_id", Some(run_id.as_str())),
        ("seed", child.seed.map(Canonical::as_str)),
        ("tenant", tenant.as_ref().map(Canonical::as_str)),
        ("type", Some(canonical::string("start").as_str())),
        ("v", Some(JOURNAL_V2.to_string().as_str())),
    ])
}

fn reachable<'m>(members: &'m Members, from: &str) -> BTreeSet<&'m str> {
    let mut reached: BTreeSet<&str> = BTreeSet::new();
    let mut frontier: Vec<&str> = members[from].reaches.iter().map(String::as_str).collect();
    while let Some(name) = frontier.pop() {
        if reached.insert(name) {
            frontier.extend(members[name].reaches.iter().map(String::as_str));
        }
    }
    reached
}

pub fn child_input(arguments: &Canonical) -> String {
    match arguments.to_value() {
        Value::Object(members) if members.len() == 1 => match members.get(CHILD_INPUT_KEY) {
            Some(Value::String(input)) => input.clone(),
            _ => arguments.as_str().to_owned(),
        },
        _ => arguments.as_str().to_owned(),
    }
}

pub fn share(
    budgets: &Budgets,
    used: &Used,
    reserved: &Allotment,
    starting: u64,
    own: &Budgets,
) -> Result<Allotment, StopReason> {
    assert!(
        starting > 0,
        "a share is taken for at least one starting child"
    );
    let per_start = |budget: u64, spent: u64, held: u64| {
        budget.saturating_sub(spent).saturating_sub(held) / starting
    };
    let model_calls = own.model_calls.min(per_start(
        budgets.model_calls,
        used.model_calls,
        reserved.model_calls,
    ));
    if model_calls == 0 {
        return Err(StopReason::BudgetModelCalls);
    }
    let steps = own
        .steps
        .min(per_start(budgets.steps, used.steps, reserved.steps));
    if steps == 0 {
        return Err(StopReason::BudgetSteps);
    }
    let tokens = match budgets.tokens {
        None => own.tokens,
        Some(budget) => {
            let shared = per_start(budget, used.tokens, reserved.tokens.unwrap_or(0));
            Some(own.tokens.map_or(shared, |own| own.min(shared)))
        }
    };
    Ok(Allotment {
        model_calls,
        steps,
        tool_calls_per_tool: own.tool_calls_per_tool.min(per_start(
            budgets.tool_calls_per_tool,
            0,
            reserved.tool_calls_per_tool,
        )),
        tokens,
    })
}

pub fn check_graph(
    root: &str,
    agents: &BTreeMap<String, Agent>,
    depth: u8,
) -> Result<(), CoreError> {
    let as_tools = |name: &str| {
        agents
            .get(name)
            .map_or(&[][..], |agent| &agent.as_tools[..])
    };
    let Some(fault) = graph_fault(
        root,
        as_tools,
        |as_tool| as_tool.agent.as_str(),
        depth,
        &mut BTreeMap::new(),
    ) else {
        return Ok(());
    };
    let root_path = Path::Root;
    let agents_path = root_path.key("agents");
    Err(fault.error(&agents_path.key(fault.agent())))
}

pub(crate) enum GraphFault<'a> {
    Cycle {
        from: &'a str,
        edge: usize,
        cycle: Vec<&'a str>,
        target: &'a str,
    },
    TooDeep {
        root: &'a str,
        depth: u8,
        chain: usize,
    },
}

impl GraphFault<'_> {
    pub(crate) fn agent(&self) -> &str {
        match self {
            GraphFault::Cycle { from, .. } => from,
            GraphFault::TooDeep { root, .. } => root,
        }
    }

    pub(crate) fn error(&self, agent: &Path) -> CoreError {
        match self {
            GraphFault::Cycle {
                edge,
                cycle,
                target,
                ..
            } => {
                let as_tools = agent.key("as_tools");
                let as_tool = as_tools.index(*edge);
                CoreError {
                    kind: ErrorKind::AgentCycle,
                    message: format!(
                        "{}: as-tool cycle {} > {target}",
                        as_tool.key("agent"),
                        cycle.join(" > ")
                    ),
                    seq: None,
                }
            }
            GraphFault::TooDeep { depth, chain, .. } => invalid_input(
                agent,
                &format!(
                    "agent_depth_limit: depth {depth} plus an as-tool chain of {chain} exceeds {MAX_DEPTH}"
                ),
            ),
        }
    }
}

pub(crate) fn graph_fault<'a, E: 'a>(
    root: &'a str,
    edges_of: impl Fn(&str) -> &'a [E],
    target_of: impl Fn(&'a E) -> &'a str,
    depth: u8,
    longest: &mut BTreeMap<&'a str, usize>,
) -> Option<GraphFault<'a>> {
    if let Some(&chain) = longest.get(root) {
        return depth_fault(root, depth, chain);
    }
    let mut walk: Vec<(&str, usize)> = vec![(root, 0)];
    let mut on_walk: BTreeSet<&str> = BTreeSet::from([root]);
    while let Some(&(name, next)) = walk.last() {
        let edges = edges_of(name);
        let Some(target) = edges.get(next).map(&target_of) else {
            let chain = edges
                .iter()
                .map(|edge| longest[target_of(edge)] + 1)
                .max()
                .unwrap_or(0);
            longest.insert(name, chain);
            walk.pop();
            on_walk.remove(name);
            continue;
        };
        if on_walk.contains(target) {
            let cycle: Vec<&str> = walk
                .iter()
                .map(|&(walked, _)| walked)
                .skip_while(|&walked| walked != target)
                .collect();
            return Some(GraphFault::Cycle {
                from: name,
                edge: next,
                cycle,
                target,
            });
        }
        if let Some(frame) = walk.last_mut() {
            frame.1 = next + 1;
        }
        if !longest.contains_key(target) {
            walk.push((target, 0));
            on_walk.insert(target);
        }
    }
    depth_fault(root, depth, longest[root])
}

pub(crate) fn depth_fault(root: &str, depth: u8, chain: usize) -> Option<GraphFault<'_>> {
    (usize::from(depth) + chain > usize::from(MAX_DEPTH)).then_some(GraphFault::TooDeep {
        root,
        depth,
        chain,
    })
}

pub(crate) fn parse_lineage(value: &Value, path: &Path) -> Result<Lineage, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["budget", "depth", "effect", "hops", "parent"])?;
    Ok(Lineage {
        parent: fields.token("parent", &RUN_ID_TOKEN)?.to_owned(),
        effect: fields.u64("effect")?,
        depth: bounded(&fields, "depth", MAX_DEPTH)?,
        hops: bounded(&fields, "hops", MAX_HOPS)?,
        budget: parse_allotment(fields.required("budget")?, &path.key("budget"))?,
    })
}

fn bounded(fields: &Fields, key: &'static str, max: u8) -> Result<u8, CoreError> {
    u8::try_from(fields.u64(key)?)
        .ok()
        .filter(|&value| value <= max)
        .ok_or_else(|| invalid_input(&fields.path.key(key), &format!("must be at most {max}")))
}

fn parse_allotment(value: &Value, path: &Path) -> Result<Allotment, CoreError> {
    let fields = Fields::of(value, path)?;
    fields.reject_unknown(&["model_calls", "steps", "tokens", "tool_calls_per_tool"])?;
    Ok(Allotment {
        model_calls: fields.u64("model_calls")?,
        steps: fields.u64("steps")?,
        tool_calls_per_tool: fields.u64("tool_calls_per_tool")?,
        tokens: fields.optional_u64("tokens")?,
    })
}

impl Lineage {
    pub fn to_value(&self) -> Value {
        json!({
            "budget": self.budget.to_value(),
            "depth": self.depth,
            "effect": self.effect,
            "hops": self.hops,
            "parent": self.parent,
        })
    }
}

impl Allotment {
    pub const NOTHING: Allotment = Allotment {
        model_calls: 0,
        steps: 0,
        tool_calls_per_tool: 0,
        tokens: None,
    };

    pub fn plus(self, other: Allotment) -> Allotment {
        Allotment {
            model_calls: self.model_calls.saturating_add(other.model_calls),
            steps: self.steps.saturating_add(other.steps),
            tool_calls_per_tool: self
                .tool_calls_per_tool
                .saturating_add(other.tool_calls_per_tool),
            tokens: match (self.tokens, other.tokens) {
                (None, None) => None,
                (held, added) => Some(held.unwrap_or(0).saturating_add(added.unwrap_or(0))),
            },
        }
    }

    pub fn minus(self, other: Allotment) -> Allotment {
        Allotment {
            model_calls: self.model_calls.saturating_sub(other.model_calls),
            steps: self.steps.saturating_sub(other.steps),
            tool_calls_per_tool: self
                .tool_calls_per_tool
                .saturating_sub(other.tool_calls_per_tool),
            tokens: self
                .tokens
                .map(|held| held.saturating_sub(other.tokens.unwrap_or(0))),
        }
    }

    pub fn cap(&self, own: &Budgets) -> Budgets {
        Budgets {
            model_calls: own.model_calls.min(self.model_calls),
            steps: own.steps.min(self.steps),
            tool_calls_per_tool: own.tool_calls_per_tool.min(self.tool_calls_per_tool),
            tokens: match (own.tokens, self.tokens) {
                (Some(own), Some(allotted)) => Some(own.min(allotted)),
                (own, allotted) => own.or(allotted),
            },
        }
    }

    pub fn to_value(&self) -> Value {
        let mut budget = json!({
            "model_calls": self.model_calls,
            "steps": self.steps,
            "tool_calls_per_tool": self.tool_calls_per_tool,
        });
        if let Some(tokens) = self.tokens {
            budget["tokens"] = tokens.into();
        }
        budget
    }
}

pub(crate) struct Tree {
    pub(crate) members: Members,
    pub(crate) memory_namespace: Option<String>,
    pub(crate) reserved: Allotment,
    children: Vec<Child>,
}

pub(crate) struct Child {
    pub(crate) effect: u64,
    pub(crate) run_id: String,
    pub(crate) agent: String,
    pub(crate) mode: Mode,
    pub(crate) status: ChildStatus,
    pub(crate) approvals: Vec<PendingApproval>,
    pub(crate) held: Allotment,
}

impl Tree {
    pub(crate) fn new(members: Members, memory_namespace: Option<String>) -> Tree {
        Tree {
            members,
            memory_namespace,
            reserved: Allotment::NOTHING,
            children: Vec::new(),
        }
    }

    fn index_of(&self, effect: u64) -> usize {
        self.children
            .binary_search_by_key(&effect, |child| child.effect)
            .unwrap_or_else(|_| panic!("effect {effect} started no child"))
    }

    pub(crate) fn child(&self, effect: u64) -> &Child {
        &self.children[self.index_of(effect)]
    }

    pub(crate) fn reserve(&mut self, child: Child) {
        self.reserved = self.reserved.plus(child.held);
        self.children.push(child);
    }

    pub(crate) fn suspend(&mut self, effect: u64, approvals: Vec<PendingApproval>) {
        let index = self.index_of(effect);
        let child = &mut self.children[index];
        child.status = ChildStatus::Suspended;
        child.approvals = approvals;
    }

    pub(crate) fn release(&mut self, effect: u64, status: ChildStatus) {
        let index = self.index_of(effect);
        let child = &mut self.children[index];
        child.status = status;
        child.approvals.clear();
        let released = std::mem::replace(&mut child.held, Allotment::NOTHING);
        self.reserved = self.reserved.minus(released);
    }

    pub(crate) fn children_json(&self) -> Option<Canonical> {
        if self.children.is_empty() {
            return None;
        }
        let children: Vec<Canonical> = self.children.iter().map(Child::to_json).collect();
        Some(canonical::array_of(&children))
    }
}

impl Child {
    fn to_json(&self) -> Canonical {
        canonical::object(&[
            ("agent", canonical::string(&self.agent).as_str()),
            (
                "approvals",
                protocol::approvals_json(&self.approvals).as_str(),
            ),
            ("effect", self.effect.to_string().as_str()),
            ("mode", canonical::string(self.mode.wire_name()).as_str()),
            ("run_id", canonical::string(&self.run_id).as_str()),
            (
                "status",
                canonical::string(self.status.wire_name()).as_str(),
            ),
        ])
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::BTreeMap;

    use super::graph_fault;

    const HUB: &str = "hub";
    const CALLERS: usize = 10;
    const LEAVES: usize = 100;

    #[test]
    fn starts_sharing_chains_walk_a_shared_sub_agent_once() {
        let leaves: Vec<String> = (0..LEAVES).map(|leaf| format!("leaf{leaf}")).collect();
        let hub_edges: Vec<&str> = leaves.iter().map(String::as_str).collect();
        let callers: Vec<String> = (0..CALLERS)
            .map(|caller| format!("caller{caller}"))
            .collect();
        let caller_edges = [HUB];
        let edge_lookups = Cell::new(0_usize);
        let edges_of = |name: &str| -> &[&str] {
            edge_lookups.set(edge_lookups.get() + 1);
            match name {
                HUB => &hub_edges,
                _ if name.starts_with("caller") => &caller_edges,
                _ => &[],
            }
        };
        let agents = CALLERS + 1 + LEAVES;
        let as_tools = CALLERS + LEAVES;
        let linear_budget = 2 * (agents + as_tools);

        let mut chains = BTreeMap::new();
        for caller in &callers {
            assert!(
                graph_fault(caller, edges_of, |target: &&str| *target, 0, &mut chains).is_none()
            );
        }

        assert!(
            edge_lookups.get() <= linear_budget,
            "{} edge lookups for {agents} agents and {as_tools} as-tools",
            edge_lookups.get()
        );
    }
}
