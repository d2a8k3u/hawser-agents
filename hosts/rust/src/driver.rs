use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::panic::resume_unwind;
use std::thread;

use hawser_agents_core::Run;
use serde_json::{Value, json};

use crate::agent_file::agent_from_file;
use crate::scenario::{COMPLETED, Close, JOURNAL_VERSION_1, STOPPED, SUSPENDED, Scenario, Suite};

pub struct ToolCall<'a> {
    pub tool: &'a str,
    pub arguments: &'a Value,
    pub key: &'a str,
}

pub type ToolOutcome = Result<Value, String>;

const ENTRIES_WITH_REASON: [&str; 2] = ["run_stopped", "run_suspended"];

#[derive(Debug)]
pub struct Drive {
    pub journal: Vec<String>,
    pub invocations: BTreeMap<String, Vec<String>>,
    pub status: String,
    pub deltas: Vec<String>,
    pub model_requests: Vec<String>,
}

impl Drive {
    pub fn output(&self) -> Option<String> {
        self.last_entry_field("run_completed", "output")
    }

    pub fn reason(&self) -> Option<String> {
        ENTRIES_WITH_REASON
            .iter()
            .find_map(|entry_type| self.last_entry_field(entry_type, "reason"))
    }

    fn last_entry_field(&self, entry_type: &str, field: &str) -> Option<String> {
        let last: Value = serde_json::from_str(self.journal.last()?).ok()?;
        if last["type"] != entry_type {
            return None;
        }
        last[field].as_str().map(str::to_owned)
    }

    pub fn golden(&self) -> String {
        self.journal
            .iter()
            .map(|entry| format!("{entry}\n"))
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum DriveError {
    Core {
        kind: String,
        message: String,
        seq: Option<u64>,
    },
    Scenario(String),
    Output(String),
}

impl fmt::Display for DriveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DriveError::Core {
                kind,
                message,
                seq: Some(seq),
            } => write!(formatter, "core error {kind} at seq {seq}: {message}"),
            DriveError::Core { kind, message, .. } => {
                write!(formatter, "core error {kind}: {message}")
            }
            DriveError::Scenario(problem) => write!(formatter, "scenario: {problem}"),
            DriveError::Output(problem) => write!(formatter, "core output: {problem}"),
        }
    }
}

impl Error for DriveError {}

pub fn drive<F>(scenario: &Scenario, tool: F) -> Result<Drive, DriveError>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    let mut driver = Driver::new(scenario, &tool);
    let output = driver.submit(&with_session(&start_input(scenario)?, scenario))?;
    driver.finish(output)
}

pub(crate) fn drive_drift<F>(scenario: &Scenario, tool: F) -> Result<Drive, DriveError>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    let runtime = scenario
        .recorded_runtime
        .as_ref()
        .ok_or_else(|| DriveError::Scenario("recorded_runtime is required".to_owned()))?;
    let mut recorded = scenario.clone();
    recorded.start["agent"]["runtime"] = runtime.clone();
    let mut drive = drive(&recorded, &tool)?;
    let mut pinned = Driver::new(scenario, &tool);
    pinned.submit(&with_session(&start_input(scenario)?, scenario))?;
    match (drive.journal.first_mut(), pinned.journal.into_iter().next()) {
        (Some(recorded_start), Some(pinned_start)) => *recorded_start = pinned_start,
        _ => return Err(DriveError::Output("start wrote no run_started".to_owned())),
    }
    Ok(drive)
}

fn start_input(scenario: &Scenario) -> Result<Value, DriveError> {
    let mut start = scenario.start.clone();
    if let Some(file) = &scenario.agent_file {
        start["agent"] = agent_from_file(&scenario.start["agent"], file)?;
    }
    Ok(start)
}

pub(crate) fn with_session(input: &Value, scenario: &Scenario) -> Value {
    let mut input = input.clone();
    if let Some(session) = &scenario.session {
        input["session"] = session.clone();
    }
    input
}

pub fn drive_resumed<F>(
    scenario: &Scenario,
    journal: &[String],
    tool: F,
) -> Result<Drive, DriveError>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    let mut driver = Driver::new(scenario, &tool);
    driver.record(journal.to_vec())?;
    let output = driver.resume()?;
    driver.finish(output)
}

pub(crate) struct Output {
    pub(crate) effects: Vec<Value>,
    pub(crate) status: String,
    pub(crate) delta: Option<String>,
    pub(crate) result: Value,
}

pub(crate) struct Call<'e> {
    pub(crate) seq: u64,
    pub(crate) call_id: &'e str,
    pub(crate) tool: &'e str,
    pub(crate) arguments: &'e Value,
    pub(crate) key: &'e str,
    pub(crate) mcp: bool,
}

struct Driver<'s, F> {
    scenario: &'s Scenario,
    tool: &'s F,
    run: Run,
    journal: Vec<String>,
    model_called_seqs: Vec<u64>,
    invocations: BTreeMap<String, Vec<String>>,
    deltas: Vec<String>,
    model_requests: Vec<String>,
    crash_after_tool: Option<&'s str>,
    close: Option<&'s Close>,
}

impl<'s, F> Driver<'s, F>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    fn new(scenario: &'s Scenario, tool: &'s F) -> Self {
        Driver {
            scenario,
            tool,
            run: Run::new(),
            journal: Vec::new(),
            model_called_seqs: Vec::new(),
            invocations: BTreeMap::new(),
            deltas: Vec::new(),
            model_requests: Vec::new(),
            crash_after_tool: scenario.crash_after_tool.as_deref(),
            close: scenario.close.as_ref(),
        }
    }

    fn finish(mut self, mut output: Output) -> Result<Drive, DriveError> {
        loop {
            let halted = output.status == SUSPENDED && output.effects.is_empty();
            output = match output.status.as_str() {
                COMPLETED | STOPPED => break,
                _ if halted && self.model_entries_left() => {
                    self.submit(&json!({"type": "continue"}))?
                }
                _ if halted => match self.close.take() {
                    Some(close) => self.submit(&close_input(close))?,
                    None => break,
                },
                _ if output.effects.is_empty() => {
                    return Err(DriveError::Output(format!(
                        "run is {} and has no outstanding effect",
                        output.status
                    )));
                }
                _ => self.round(&output.effects)?,
            };
        }
        Ok(Drive {
            journal: self.journal,
            invocations: self.invocations,
            status: output.status,
            deltas: self.deltas,
            model_requests: self.model_requests,
        })
    }

    fn model_entries_left(&self) -> bool {
        self.model_called_seqs.len() < self.scenario.model.len()
    }

    fn round(&mut self, effects: &[Value]) -> Result<Output, DriveError> {
        let calls = effects
            .iter()
            .filter(|effect| effect["type"] == "tool_call")
            .map(tool_call)
            .collect::<Result<Vec<_>, _>>()?;
        let scripted = calls
            .iter()
            .map(|call| scripted_outcome(self.scenario, call))
            .collect::<Result<Vec<_>, _>>()?;
        let outcomes = invoke(self.tool, &calls, scripted, &mut self.invocations);
        if let Some(crashed) = self.crash_after_tool
            && calls.iter().any(|call| call.call_id == crashed)
        {
            self.crash_after_tool = None;
            self.run = Run::new();
            return self.resume();
        }
        let mut results = in_result_order(
            &self.scenario.result_order,
            calls.iter().zip(outcomes).collect(),
        )?
        .into_iter();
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
                "model_call" => self.model_reply(effect)?,
                "approval_request" => approval_input(self.scenario, effect)?,
                "tool_interrupted" => {
                    json!({"type": "tool_interrupted", "effect": number(effect, "seq")?})
                }
                other => {
                    return Err(DriveError::Output(format!("unknown effect type {other}")));
                }
            };
            let output = self.submit(&input)?;
            next.effects.extend(output.effects);
            next.status = output.status;
            next.result = output.result;
        }
        Ok(next)
    }

    fn model_reply(&mut self, effect: &Value) -> Result<Value, DriveError> {
        let seq = number(effect, "seq")?;
        self.model_requests
            .push(text(effect, "request")?.to_owned());
        let index = self
            .model_called_seqs
            .iter()
            .filter(|&&called| called < seq)
            .count();
        let scenario = self.scenario;
        let entry = scenario
            .model
            .get(index)
            .ok_or_else(|| DriveError::Scenario(format!("model[{index}] is missing")))?;
        for batch in entry.stream_inputs(seq) {
            let streamed = self.submit(&batch)?;
            if !streamed.effects.is_empty() {
                return Err(DriveError::Output(format!(
                    "model_stream for effect {seq} emitted effects"
                )));
            }
        }
        Ok(entry.model_result(seq))
    }

    fn resume(&mut self) -> Result<Output, DriveError> {
        let mut input = json!({"type": "resume", "journal": self.journal});
        match self.scenario.suite {
            Suite::Governance => input["v"] = json!(JOURNAL_VERSION_1),
            Suite::Drift => input["v"] = self.scenario.start["v"].clone(),
            Suite::Core | Suite::Providers | Suite::Composition => {}
        }
        self.submit(&with_session(&input, self.scenario))
    }

    fn submit(&mut self, input: &Value) -> Result<Output, DriveError> {
        let input = serde_json::to_vec(input).expect("a JSON value always encodes");
        let doc = self.run.handle_json(&input);
        let (entries, output) = parse_output(&doc)?;
        self.record(entries)?;
        self.deltas.extend(output.delta.clone());
        Ok(output)
    }

    fn record(&mut self, entries: Vec<String>) -> Result<(), DriveError> {
        for entry in entries {
            let parsed: Value = serde_json::from_str(&entry)
                .map_err(|error| DriveError::Output(format!("journal entry: {error}")))?;
            if parsed["type"] == "model_called" {
                self.model_called_seqs.push(number(&parsed, "seq")?);
            }
            self.journal.push(entry);
        }
        Ok(())
    }
}

pub(crate) fn invoke<F>(
    tool: &F,
    calls: &[Call<'_>],
    scripted: Vec<Option<ToolOutcome>>,
    invocations: &mut BTreeMap<String, Vec<String>>,
) -> Vec<ToolOutcome>
where
    F: Fn(&ToolCall<'_>) -> ToolOutcome + Sync,
{
    for call in calls {
        invocations
            .entry(call.call_id.to_owned())
            .or_default()
            .push(call.key.to_owned());
    }
    thread::scope(|scope| {
        let running: Vec<_> = calls
            .iter()
            .zip(scripted)
            .map(|(call, scripted)| {
                scope.spawn(move || {
                    scripted.unwrap_or_else(|| {
                        tool(&ToolCall {
                            tool: call.tool,
                            arguments: call.arguments,
                            key: call.key,
                        })
                    })
                })
            })
            .collect();
        running
            .into_iter()
            .map(|invocation| {
                invocation
                    .join()
                    .unwrap_or_else(|panic| resume_unwind(panic))
            })
            .collect()
    })
}

pub(crate) fn scripted_outcome(
    scenario: &Scenario,
    call: &Call<'_>,
) -> Result<Option<ToolOutcome>, DriveError> {
    match scenario.tool_outputs.get(call.call_id) {
        Some(outcome) => Ok(Some(outcome.clone())),
        None if call.mcp => Err(DriveError::Scenario(format!(
            "tool_outputs.{} is missing for MCP tool {}",
            call.call_id, call.tool
        ))),
        None => Ok(None),
    }
}

pub(crate) fn in_result_order<'c, T>(
    order: &[String],
    mut results: Vec<(&'c Call<'c>, T)>,
) -> Result<Vec<(&'c Call<'c>, T)>, DriveError> {
    let position = |call: &Call<'_>| order.iter().position(|id| id == call.call_id);
    let listed = results
        .iter()
        .filter(|(call, _)| position(call).is_some())
        .count();
    if listed == 0 {
        return Ok(results);
    }
    if listed != results.len() {
        return Err(DriveError::Scenario(
            "result_order must list every tool call of a round or none".to_owned(),
        ));
    }
    results.sort_by_key(|(call, _)| position(call));
    Ok(results)
}

pub(crate) fn tool_call(effect: &Value) -> Result<Call<'_>, DriveError> {
    Ok(Call {
        seq: number(effect, "seq")?,
        call_id: text(effect, "call_id")?,
        tool: text(effect, "tool")?,
        arguments: effect
            .get("arguments")
            .ok_or_else(|| DriveError::Output("tool_call effect without arguments".to_owned()))?,
        key: text(effect, "key")?,
        mcp: effect.get("mcp").is_some(),
    })
}

pub(crate) fn approval_input(scenario: &Scenario, effect: &Value) -> Result<Value, DriveError> {
    let seq = number(effect, "seq")?;
    let call_id = text(effect, "call_id")?;
    let approval = scenario
        .approvals
        .get(call_id)
        .ok_or_else(|| DriveError::Scenario(format!("approvals.{call_id} is missing")))?;
    let mut input = json!({"type": "approval", "effect": seq, "approved": approval.approved});
    if let Some(reason) = &approval.reason {
        input["reason"] = json!(reason);
    }
    if let Some(actor) = &approval.actor {
        input["actor"] = json!(actor);
    }
    Ok(input)
}

pub(crate) fn close_input(close: &Close) -> Value {
    let mut input = json!({"type": "close"});
    if let Some(actor) = &close.actor {
        input["actor"] = json!(actor);
    }
    input
}

pub(crate) fn tool_result(seq: u64, outcome: ToolOutcome) -> Value {
    match outcome {
        Ok(output) => json!({"type": "tool_result", "effect": seq, "output": output}),
        Err(message) => {
            json!({"type": "tool_result", "effect": seq, "error": {"message": message}})
        }
    }
}

pub(crate) fn parse_output(doc: &str) -> Result<(Vec<String>, Output), DriveError> {
    let doc: Value = serde_json::from_str(doc)
        .map_err(|error| DriveError::Output(format!("unparseable doc: {error}")))?;
    if let Some(error) = doc.get("error") {
        return Err(core_error(error)?);
    }
    let ok = doc
        .get("ok")
        .ok_or_else(|| DriveError::Output("doc is neither ok nor error".to_owned()))?;
    let entries = ok["entries"]
        .as_array()
        .ok_or_else(|| DriveError::Output("ok.entries must be an array".to_owned()))?
        .iter()
        .map(|entry| {
            entry
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| DriveError::Output("ok.entries must hold strings".to_owned()))
        })
        .collect::<Result<_, _>>()?;
    let effects = ok["effects"]
        .as_array()
        .ok_or_else(|| DriveError::Output("ok.effects must be an array".to_owned()))?
        .clone();
    let status = text(ok, "status")?.to_owned();
    let delta = ok.get("stream").map(stream_text).transpose()?.flatten();
    Ok((
        entries,
        Output {
            effects,
            status,
            delta,
            result: ok.get("result").cloned().unwrap_or(Value::Null),
        },
    ))
}

fn stream_text(stream: &Value) -> Result<Option<String>, DriveError> {
    let mut joined: Option<String> = None;
    let items = stream
        .as_array()
        .ok_or_else(|| DriveError::Output("ok.stream must be an array".to_owned()))?;
    for item in items {
        if text(item, "type")? == "text_delta" {
            joined.get_or_insert_default().push_str(text(item, "text")?);
        }
    }
    Ok(joined)
}

pub(crate) fn core_error(error: &Value) -> Result<DriveError, DriveError> {
    Ok(DriveError::Core {
        kind: text(error, "kind")?.to_owned(),
        message: text(error, "message")?.to_owned(),
        seq: error.get("seq").and_then(Value::as_u64),
    })
}

pub(crate) fn text<'v>(value: &'v Value, key: &str) -> Result<&'v str, DriveError> {
    value[key]
        .as_str()
        .ok_or_else(|| DriveError::Output(format!("{key} must be a string")))
}

pub(crate) fn number(value: &Value, key: &str) -> Result<u64, DriveError> {
    value[key]
        .as_u64()
        .ok_or_else(|| DriveError::Output(format!("{key} must be an unsigned integer")))
}
