use std::collections::{BTreeMap, BTreeSet};
use std::iter;

use hawser_agents_core::Run;
use serde_json::{Map, Value, json};

use crate::agent_file::start_from_file;
use crate::driver::{
    Drive, DriveError, Output, ToolCall, ToolOutcome, approval_input, close_input, in_result_order,
    invoke, number, parse_output, scripted_outcome, text, tool_call, tool_result, with_session,
};
use crate::scenario::{
    COMPLETED, Close, JOURNAL_VERSION_2, MemoryQuery, STOPPED, SUSPENDED, Scenario,
};

const MAX_INPUTS_PER_RUN: usize = 10_000;
const MAX_HANDOFF_HOPS: usize = 8;
const HANDOFF: &str = "handoff";
const WORKFLOW: &str = "workflow";
const CLOSED: &str = "closed";
const APPROVAL_REQUEST: &str = "approval_request";
const SPENT_COUNTERS: [&str; 3] = ["model_calls", "steps", "tokens"];
const NO_ACTOR: Close = Close { actor: None };

#[derive(Clone, Debug, Default)]
pub struct Replies {
    given: BTreeMap<(String, usize), usize>,
    next: BTreeMap<String, usize>,
}

impl Replies {
    fn index(&mut self, run_id: &str, ordinal: usize, agent: &str) -> usize {
        let next = self.next.entry(agent.to_owned()).or_default();
        *self
            .given
            .entry((run_id.to_owned(), ordinal))
            .or_insert_with(|| {
                let index = *next;
                *next += 1;
                index
            })
    }
}

#[derive(Debug)]
pub struct TreeDrive {
    pub outcome: Drive,
    pub runs: BTreeMap<String, Vec<String>>,
    pub appended: Vec<String>,
    pub replies: Replies,
    pub peak_children_in_flight: usize,
    pub crashes: usize,
}

impl TreeDrive {
    pub fn goldens(&self) -> BTreeMap<String, String> {
        self.runs
            .iter()
            .map(|(run_id, journal)| {
                let golden = journal.iter().map(|entry| format!("{entry}\n")).collect();
                (run_id.clone(), golden)
            })
            .collect()
    }

    fn journals_after(&self, appended: &[String]) -> BTreeMap<String, Vec<String>> {
        let mut lengths: BTreeMap<&str, usize> = BTreeMap::new();
        for run_id in appended {
            *lengths.entry(run_id).or_default() += 1;
        }
        lengths
            .into_iter()
            .map(|(run_id, length)| (run_id.to_owned(), self.runs[run_id][..length].to_vec()))
            .collect()
    }
}

pub fn drive_tree<F>(scenario: &Scenario, tool: F) -> Result<TreeDrive, DriveError>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    Tree::new(
        scenario,
        &tool,
        BTreeMap::new(),
        Vec::new(),
        Replies::default(),
    )?
    .drive(Begin::Start)
}

pub fn drive_tree_from<F>(
    scenario: &Scenario,
    recorded: &TreeDrive,
    entries: usize,
    tool: F,
) -> Result<TreeDrive, DriveError>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    let appended = recorded.appended.get(..entries).ok_or_else(|| {
        DriveError::Scenario(format!(
            "the recorded drive appended {} entries, not {entries}",
            recorded.appended.len()
        ))
    })?;
    let runs = recorded.journals_after(appended);
    Tree::new(
        scenario,
        &tool,
        runs,
        appended.to_vec(),
        recorded.replies.clone(),
    )?
    .drive(Begin::Resume)
}

enum Stop {
    Crash,
    Failed(DriveError),
}

impl From<DriveError> for Stop {
    fn from(error: DriveError) -> Self {
        Stop::Failed(error)
    }
}

type Step<T> = Result<T, Stop>;

#[derive(Clone, Copy)]
enum Begin {
    Start,
    Resume,
}

#[derive(Clone, Copy)]
enum Follow {
    Resume,
    Close,
}

struct Node {
    run: Run,
    run_id: String,
    agent: String,
    approvals: Vec<Value>,
    handoff: Option<Box<Opened>>,
}

impl Node {
    fn new(run_id: &str, agent: &str) -> Node {
        Node {
            run: Run::new(),
            run_id: run_id.to_owned(),
            agent: agent.to_owned(),
            approvals: Vec::new(),
            handoff: None,
        }
    }
}

struct Opened {
    node: Node,
    output: Output,
}

struct Outcome {
    node: Node,
    output: Output,
    chain: Vec<String>,
    spent: Option<Value>,
}

struct Tree<'s, F> {
    scenario: &'s Scenario,
    tool: &'s F,
    root_start: Value,
    root_id: String,
    runs: BTreeMap<String, Vec<String>>,
    appended: Vec<String>,
    replies: Replies,
    inputs: BTreeMap<String, usize>,
    crash_points: BTreeMap<String, usize>,
    crashes: usize,
    decided: BTreeSet<(String, String)>,
    close: Option<&'s Close>,
    invocations: BTreeMap<String, Vec<String>>,
    peak_children_in_flight: usize,
}

impl<'s, F> Tree<'s, F>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    fn new(
        scenario: &'s Scenario,
        tool: &'s F,
        runs: BTreeMap<String, Vec<String>>,
        appended: Vec<String>,
        replies: Replies,
    ) -> Result<Self, DriveError> {
        let root_start = match &scenario.agent_file {
            Some(file) => start_from_file(&scenario.start, file)?,
            None => scenario.start.clone(),
        };
        Ok(Tree {
            scenario,
            tool,
            root_id: text(&root_start, "run_id")?.to_owned(),
            root_start,
            runs,
            appended,
            replies,
            inputs: BTreeMap::new(),
            crash_points: scenario.crash_after_entries.clone(),
            crashes: 0,
            decided: BTreeSet::new(),
            close: scenario.close.as_ref(),
            invocations: BTreeMap::new(),
            peak_children_in_flight: 0,
        })
    }

    fn drive(mut self, mut begin: Begin) -> Result<TreeDrive, DriveError> {
        loop {
            match self.settle_tree(begin) {
                Ok(outcome) => return Ok(self.finish(outcome)),
                Err(Stop::Crash) => begin = Begin::Resume,
                Err(Stop::Failed(error)) => return Err(error),
            }
        }
    }

    fn finish(self, outcome: Outcome) -> TreeDrive {
        let journal = self.runs[&outcome.node.run_id].clone();
        TreeDrive {
            outcome: Drive {
                journal,
                invocations: self.invocations,
                status: outcome.output.status,
                deltas: Vec::new(),
                model_requests: Vec::new(),
            },
            runs: self.runs,
            appended: self.appended,
            replies: self.replies,
            peak_children_in_flight: self.peak_children_in_flight,
            crashes: self.crashes,
        }
    }

    fn settle_tree(&mut self, begin: Begin) -> Step<Outcome> {
        let mut outcome = match begin {
            Begin::Start => {
                let (root_id, root_start) = (self.root_id.clone(), self.root_start.clone());
                let root = self.create(&root_id, &root_start)?;
                self.through_handoffs(root, Follow::Resume)?
            }
            Begin::Resume => self.resume_tree()?,
        };
        while outcome.output.status == SUSPENDED {
            let requests: Vec<&Value> = outcome.node.approvals.iter().collect();
            let pending =
                self.decidable(&outcome.node.run_id, &requests, &outcome.output.result)?;
            if let Some((holder, call_id)) = pending {
                outcome = self.approve(&holder, &call_id)?.ok_or_else(|| {
                    DriveError::Output(format!(
                        "run {holder} no longer requests the approval of call {call_id}"
                    ))
                })?;
            } else if let Some(close) = self.close.take() {
                let Outcome { mut node, .. } = outcome;
                let output = self.submit(&mut node, &close_input(close))?;
                outcome = self.through_handoffs(Opened { node, output }, Follow::Close)?;
            } else {
                break;
            }
        }
        Ok(outcome)
    }

    fn resume_tree(&mut self) -> Step<Outcome> {
        if let Some((holder, call_id)) = self.decidable_after_replay()?
            && let Some(outcome) = self.approve(&holder, &call_id)?
        {
            return Ok(outcome);
        }
        let root_id = self.root_id.clone();
        let root = self.open(&root_id)?;
        self.through_handoffs(root, Follow::Resume)
    }

    fn decidable_after_replay(&mut self) -> Step<Option<(String, String)>> {
        let root_id = self.root_id.clone();
        let mut opened = self.open(&root_id)?;
        for _ in 0..=MAX_HANDOFF_HOPS {
            let Some(target) = handed_off_to(&opened.output.result)? else {
                if opened.output.status != SUSPENDED {
                    return Ok(None);
                }
                let requests: Vec<&Value> = opened
                    .output
                    .effects
                    .iter()
                    .filter(|effect| effect["type"] == APPROVAL_REQUEST)
                    .collect();
                return Ok(self.decidable(
                    &opened.node.run_id,
                    &requests,
                    &opened.output.result,
                )?);
            };
            let source = opened.node.run_id.clone();
            opened = self.open_target(&source, &opened.output.result, &target, Follow::Resume)?;
        }
        Err(DriveError::Output(format!(
            "run {root_id} hands off beyond {MAX_HANDOFF_HOPS} hops"
        ))
        .into())
    }

    fn decidable(
        &self,
        run_id: &str,
        requests: &[&Value],
        result: &Value,
    ) -> Result<Option<(String, String)>, DriveError> {
        let mut pending = Vec::new();
        for request in requests {
            pending.push((run_id.to_owned(), text(request, "call_id")?.to_owned()));
        }
        for approval in child_approvals(result)? {
            pending.push((
                text(&approval, "run_id")?.to_owned(),
                text(&approval, "call_id")?.to_owned(),
            ));
        }
        Ok(pending.into_iter().find(|pending| {
            !self.decided.contains(pending) && self.scenario.approvals.contains_key(&pending.1)
        }))
    }

    fn approve(&mut self, holder: &str, call_id: &str) -> Step<Option<Outcome>> {
        self.decided.insert((holder.to_owned(), call_id.to_owned()));
        let Opened {
            mut node,
            mut output,
        } = self.open(holder)?;
        let Some(position) = output
            .effects
            .iter()
            .position(|effect| effect["type"] == APPROVAL_REQUEST && effect["call_id"] == call_id)
        else {
            return Ok(None);
        };
        let request = output.effects.remove(position);
        let decided = self.submit(&mut node, &approval_input(self.scenario, &request)?)?;
        let mut effects = output.effects;
        effects.extend(decided.effects);
        let output = Output { effects, ..decided };
        let outcome = self.through_handoffs(Opened { node, output }, Follow::Resume)?;
        if holder == self.root_id {
            return Ok(Some(outcome));
        }
        let root_id = self.root_id.clone();
        let root = self.open(&root_id)?;
        Ok(Some(self.through_handoffs(root, Follow::Resume)?))
    }

    fn through_handoffs(&mut self, opened: Opened, follow: Follow) -> Step<Outcome> {
        let Opened {
            mut node,
            mut output,
        } = self.settle(opened)?;
        let mut chain = Vec::new();
        let mut spent = vec![output.result.get("spent").cloned()];
        while let Some(target) = handed_off_to(&output.result)? {
            if chain.len() == MAX_HANDOFF_HOPS {
                return Err(DriveError::Output(format!(
                    "run {} hands off beyond {MAX_HANDOFF_HOPS} hops",
                    node.run_id
                ))
                .into());
            }
            let opened = match node.handoff.take() {
                Some(opened) => *opened,
                None => self.open_target(&node.run_id, &output.result, &target, follow)?,
            };
            chain.push(target);
            let settled = self.settle(opened)?;
            spent.push(settled.output.result.get("spent").cloned());
            node = settled.node;
            output = settled.output;
        }
        Ok(Outcome {
            node,
            output,
            chain,
            spent: summed_spent(&spent)?,
        })
    }

    fn open_target(
        &mut self,
        source: &str,
        source_result: &Value,
        target: &str,
        follow: Follow,
    ) -> Step<Opened> {
        self.check_link(target, source, child_effect(source_result, target)?)?;
        let opened = self.open(target)?;
        match follow {
            Follow::Resume => Ok(opened),
            Follow::Close => self.closing(opened),
        }
    }

    fn settle(&mut self, opened: Opened) -> Step<Opened> {
        let Opened {
            mut node,
            mut output,
        } = opened;
        loop {
            let (approvals, work): (Vec<Value>, Vec<Value>) = std::mem::take(&mut output.effects)
                .into_iter()
                .partition(|effect| effect["type"] == APPROVAL_REQUEST);
            node.approvals.extend(approvals);
            if work.is_empty() {
                if [COMPLETED, STOPPED, SUSPENDED].contains(&output.status.as_str()) {
                    return Ok(Opened { node, output });
                }
                return Err(DriveError::Output(format!(
                    "run {} is {} and has no outstanding effect",
                    node.run_id, output.status
                ))
                .into());
            }
            output = self.round(&mut node, &work, &output.result)?;
        }
    }

    fn round(&mut self, node: &mut Node, effects: &[Value], result: &Value) -> Step<Output> {
        let tool_effects: Vec<&Value> = effects
            .iter()
            .filter(|effect| effect["type"] == "tool_call")
            .collect();
        let calls = tool_effects
            .iter()
            .map(|effect| tool_call(effect))
            .collect::<Result<Vec<_>, _>>()?;
        let scripted = tool_effects
            .iter()
            .zip(&calls)
            .map(|(effect, call)| match effect.get("memory") {
                Some(memory) => self.memory_outcome(memory, call.arguments).map(Some),
                None => scripted_outcome(self.scenario, call),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let outcomes = invoke(self.tool, &calls, scripted, &mut self.invocations);
        let mut results = in_result_order(
            &self.scenario.result_order,
            calls.iter().zip(outcomes).collect(),
        )?
        .into_iter();
        let mut closing = closed_children(effects)?;
        self.peak_children_in_flight = self
            .peak_children_in_flight
            .max(children_in_flight(effects, &closing)?);
        let mut next = Output {
            effects: Vec::new(),
            status: String::new(),
            delta: None,
            result: Value::Null,
        };
        for effect in effects {
            let input = match text(effect, "type")? {
                "tool_call" => {
                    let (call, outcome) = results
                        .next()
                        .expect("one tool result per tool_call effect");
                    tool_result(call.seq, outcome)
                }
                "model_call" => self.model_reply(node, effect)?,
                "child_run" if closing.contains(text(effect, "run_id")?) => continue,
                "child_run" => self.child(node, effect)?,
                "close_child" => self.close_child(&node.run_id, effect, result)?,
                other => {
                    return Err(DriveError::Output(format!("unknown effect type {other}")).into());
                }
            };
            let output = self.submit(node, &input)?;
            closing.extend(closed_children(&output.effects)?);
            next.effects.extend(output.effects);
            next.status = output.status;
            next.result = output.result;
        }
        Ok(next)
    }

    fn child(&mut self, parent: &mut Node, effect: &Value) -> Step<Value> {
        let seq = number(effect, "seq")?;
        let run_id = text(effect, "run_id")?;
        let opened = if self.runs.contains_key(run_id) {
            self.check_link(run_id, &parent.run_id, seq)?;
            self.open(run_id)?
        } else {
            let start = effect
                .get("start")
                .filter(|start| start.is_object())
                .ok_or_else(|| {
                    DriveError::Output("child_run.start must be an object".to_owned())
                })?;
            self.create(run_id, start)?
        };
        if text(effect, "mode")? == HANDOFF {
            parent.handoff = Some(Box::new(opened));
            return Ok(json!({"type": "child_created", "effect": seq}));
        }
        let outcome = self.through_handoffs(opened, Follow::Resume)?;
        Ok(child_result(seq, &outcome)?)
    }

    fn close_child(&mut self, parent: &str, effect: &Value, result: &Value) -> Step<Value> {
        let run_id = text(effect, "run_id")?;
        let seq = child_effect(result, run_id)?;
        if !self.runs.contains_key(run_id) {
            return Ok(never_started_closed(seq));
        }
        self.check_link(run_id, parent, seq)?;
        let opened = self.open(run_id)?;
        let opened = self.closing(opened)?;
        let outcome = self.through_handoffs(opened, Follow::Close)?;
        Ok(child_result(seq, &outcome)?)
    }

    fn closing(&mut self, opened: Opened) -> Step<Opened> {
        if [COMPLETED, STOPPED].contains(&opened.output.status.as_str()) {
            return Ok(opened);
        }
        let mut node = opened.node;
        let output = self.submit(&mut node, &close_input(&NO_ACTOR))?;
        Ok(Opened { node, output })
    }

    fn create(&mut self, run_id: &str, start: &Value) -> Step<Opened> {
        let mut node = Node::new(run_id, started_name(start)?);
        let output = self.submit(&mut node, &with_session(start, self.scenario))?;
        Ok(Opened { node, output })
    }

    fn open(&mut self, run_id: &str) -> Step<Opened> {
        let started = self.started(run_id)?;
        let mut node = Node::new(run_id, started_name(&started)?);
        let resume =
            json!({"type": "resume", "v": JOURNAL_VERSION_2, "journal": self.runs[run_id]});
        let output = self.submit(&mut node, &with_session(&resume, self.scenario))?;
        Ok(Opened { node, output })
    }

    fn started(&self, run_id: &str) -> Result<Value, DriveError> {
        let first = self
            .runs
            .get(run_id)
            .and_then(|journal| journal.first())
            .ok_or_else(|| DriveError::Output(format!("run {run_id} is not in the store")))?;
        serde_json::from_str(first)
            .map_err(|error| DriveError::Output(format!("run {run_id} first entry: {error}")))
    }

    fn check_link(&self, run_id: &str, parent: &str, effect: u64) -> Result<(), DriveError> {
        let lineage = &self.started(run_id)?["lineage"];
        if lineage["parent"] == parent && lineage["effect"] == effect {
            return Ok(());
        }
        Err(DriveError::Output(format!(
            "run {run_id} is not the child of {parent} at effect {effect}"
        )))
    }

    fn submit(&mut self, node: &mut Node, input: &Value) -> Step<Output> {
        let inputs = self.inputs.entry(node.run_id.clone()).or_default();
        *inputs += 1;
        if *inputs > MAX_INPUTS_PER_RUN {
            return Err(DriveError::Scenario(format!(
                "run {} needs more than {MAX_INPUTS_PER_RUN} inputs",
                node.run_id
            ))
            .into());
        }
        let input = serde_json::to_vec(input).expect("a JSON value always encodes");
        let (entries, output) = parse_output(&node.run.handle_json(&input))?;
        let journal = self.runs.entry(node.run_id.clone()).or_default();
        let before = journal.len();
        journal.extend(entries);
        let after = journal.len();
        self.appended
            .extend(iter::repeat_n(node.run_id.clone(), after - before));
        if let Some(&crash_at) = self.crash_points.get(&node.run_id)
            && before < crash_at
            && crash_at <= after
        {
            self.crash_points.remove(&node.run_id);
            self.crashes += 1;
            return Err(Stop::Crash);
        }
        Ok(output)
    }

    fn model_reply(&mut self, node: &mut Node, effect: &Value) -> Step<Value> {
        let seq = number(effect, "seq")?;
        let ordinal = self.model_calls_before(&node.run_id, seq)?;
        let index = self.replies.index(&node.run_id, ordinal, &node.agent);
        let scenario = self.scenario;
        let entry = scenario.replies(&node.agent).get(index).ok_or_else(|| {
            DriveError::Scenario(format!(
                "model reply {index} of agent {} is missing",
                node.agent
            ))
        })?;
        for batch in entry.stream_inputs(seq) {
            let streamed = self.submit(node, &batch)?;
            if !streamed.effects.is_empty() {
                return Err(DriveError::Output(format!(
                    "model_stream for effect {seq} emitted effects"
                ))
                .into());
            }
        }
        Ok(entry.model_result(seq))
    }

    fn model_calls_before(&self, run_id: &str, seq: u64) -> Result<usize, DriveError> {
        let mut calls = 0;
        for entry in &self.runs[run_id] {
            let entry: Value = serde_json::from_str(entry)
                .map_err(|error| DriveError::Output(format!("journal entry: {error}")))?;
            if entry["type"] == "model_called" && number(&entry, "seq")? < seq {
                calls += 1;
            }
        }
        Ok(calls)
    }

    fn memory_outcome(&self, memory: &Value, arguments: &Value) -> Result<ToolOutcome, DriveError> {
        match text(memory, "op")? {
            "write" => {
                let ids = memory
                    .get("ids")
                    .filter(|ids| ids.is_array())
                    .ok_or_else(|| DriveError::Output("memory.ids must be an array".to_owned()))?;
                Ok(Ok(json!({"ids": ids})))
            }
            "search" => {
                let query = MemoryQuery {
                    tenant: text(&self.scenario.start, "tenant")?.to_owned(),
                    namespace: text(memory, "namespace")?.to_owned(),
                    query: text(arguments, "query")?.to_owned(),
                };
                let hits = self
                    .scenario
                    .memory_hits
                    .get(&query)
                    .cloned()
                    .unwrap_or_default();
                Ok(Ok(json!({"hits": hits})))
            }
            other => Err(DriveError::Output(format!("unknown memory op {other}"))),
        }
    }
}

fn closed_children(effects: &[Value]) -> Result<BTreeSet<String>, DriveError> {
    effects
        .iter()
        .filter(|effect| effect["type"] == "close_child")
        .map(|effect| text(effect, "run_id").map(str::to_owned))
        .collect()
}

fn children_in_flight(effects: &[Value], closing: &BTreeSet<String>) -> Result<usize, DriveError> {
    let mut in_flight = 0;
    for effect in effects
        .iter()
        .filter(|effect| effect["type"] == "child_run")
    {
        if !closing.contains(text(effect, "run_id")?) {
            in_flight += 1;
        }
    }
    Ok(in_flight)
}

fn started_name(start: &Value) -> Result<&str, DriveError> {
    let system = match start.get(WORKFLOW) {
        Some(workflow) => workflow,
        None => &start["agent"],
    };
    text(system, "name")
}

fn handed_off_to(result: &Value) -> Result<Option<String>, DriveError> {
    let Some(targets) = result.get("handed_off_to") else {
        return Ok(None);
    };
    match targets.as_array().map(Vec::as_slice) {
        Some([target]) => Ok(Some(
            target
                .as_str()
                .ok_or_else(|| DriveError::Output("handed_off_to[0] must be a string".to_owned()))?
                .to_owned(),
        )),
        _ => Err(DriveError::Output(
            "handed_off_to must hold exactly one run id".to_owned(),
        )),
    }
}

fn children_of(result: &Value) -> Result<&[Value], DriveError> {
    match result.get("children") {
        None => Ok(&[]),
        Some(children) => children
            .as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| DriveError::Output("result.children must be an array".to_owned())),
    }
}

fn child_effect(result: &Value, run_id: &str) -> Result<u64, DriveError> {
    let child = children_of(result)?
        .iter()
        .find(|child| child["run_id"] == run_id)
        .ok_or_else(|| DriveError::Output(format!("result.children does not list run {run_id}")))?;
    number(child, "effect")
}

fn child_approvals(result: &Value) -> Result<Vec<Value>, DriveError> {
    let mut approvals = Vec::new();
    for child in children_of(result)? {
        let listed = child["approvals"].as_array().ok_or_else(|| {
            DriveError::Output("result.children[].approvals must be an array".to_owned())
        })?;
        approvals.extend(listed.iter().cloned());
    }
    Ok(approvals)
}

fn child_result(seq: u64, outcome: &Outcome) -> Result<Value, DriveError> {
    let Outcome {
        node,
        output,
        chain,
        spent,
    } = outcome;
    let spent = spent.as_ref().ok_or_else(|| {
        DriveError::Output(format!("child run {} reports no spent budget", node.run_id))
    })?;
    let status = output.status.as_str();
    let mut input =
        json!({"type": "child_result", "effect": seq, "status": status, "spent": spent});
    match status {
        COMPLETED => input["output"] = json!(text(&output.result, "output")?),
        STOPPED => input["code"] = json!(text(&output.result, "reason")?),
        SUSPENDED => {
            let mut approvals = Vec::new();
            for effect in &node.approvals {
                approvals.push(json!({"run_id": node.run_id, "call_id": text(effect, "call_id")?}));
            }
            approvals.extend(child_approvals(&output.result)?);
            input["approvals"] = Value::Array(approvals);
        }
        other => {
            return Err(DriveError::Output(format!(
                "child run {} settled as {other}",
                node.run_id
            )));
        }
    }
    if !chain.is_empty() && status != SUSPENDED {
        input["handed_off_to"] = json!(chain);
    }
    Ok(input)
}

fn never_started_closed(seq: u64) -> Value {
    let mut spent: Map<String, Value> = SPENT_COUNTERS
        .iter()
        .map(|counter| ((*counter).to_owned(), json!(0)))
        .collect();
    spent.insert("tools".to_owned(), json!({}));
    json!({"type": "child_result", "effect": seq, "status": STOPPED, "code": CLOSED, "spent": spent})
}

fn summed_spent(spent: &[Option<Value>]) -> Result<Option<Value>, DriveError> {
    let present: Vec<&Value> = spent.iter().flatten().collect();
    if present.is_empty() {
        return Ok(None);
    }
    let mut summed = Map::new();
    for counter in SPENT_COUNTERS {
        let mut total: u64 = 0;
        for counters in &present {
            total += number(counters, counter)?;
        }
        summed.insert(counter.to_owned(), json!(total));
    }
    let mut tools: BTreeMap<String, u64> = BTreeMap::new();
    for counters in &present {
        let dispatched = counters["tools"]
            .as_object()
            .ok_or_else(|| DriveError::Output("spent.tools must be an object".to_owned()))?;
        for (tool, calls) in dispatched {
            let calls = calls.as_u64().ok_or_else(|| {
                DriveError::Output(format!("spent.tools.{tool} must be an unsigned integer"))
            })?;
            *tools.entry(tool.clone()).or_default() += calls;
        }
    }
    summed.insert("tools".to_owned(), json!(tools));
    Ok(Some(Value::Object(summed)))
}
