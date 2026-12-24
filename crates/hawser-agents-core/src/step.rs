use crate::canonical::Canonical;
use crate::codec::stream::StreamItem;
use crate::journal::{Decision, Decisions, Entry};

pub(crate) const CHILD_RUN: &str = "child_run";

pub struct Step {
    pub entries: Vec<Canonical>,
    pub events: Vec<Canonical>,
    pub effects: Vec<u64>,
    pub stream: Vec<StreamItem>,
}

pub(crate) struct StepBuilder<'r> {
    next_seq: u64,
    version: u64,
    capture_content: bool,
    recorded: Decisions<'r>,
    step: Step,
}

impl<'r> StepBuilder<'r> {
    pub(crate) fn new(
        next_seq: u64,
        version: u64,
        capture_content: bool,
        recorded: Decisions<'r>,
    ) -> StepBuilder<'r> {
        StepBuilder {
            next_seq,
            version,
            capture_content,
            recorded,
            step: Step {
                entries: Vec::new(),
                events: Vec::new(),
                effects: Vec::new(),
                stream: Vec::new(),
            },
        }
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub(crate) fn recorded(&self) -> Option<&'r Decision> {
        self.recorded.at(self.next_seq)
    }

    pub(crate) fn recorded_ahead(&self) -> &'r [Decision] {
        self.recorded.from(self.next_seq)
    }

    pub(crate) fn entry(&mut self, entry: Entry) -> u64 {
        let seq = self.next_seq;
        self.step.entries.push(entry.encode(seq, self.version));
        self.step
            .events
            .push(entry.event(seq, self.capture_content));
        self.next_seq += 1;
        seq
    }

    pub(crate) fn effect(&mut self, entry: Entry) -> u64 {
        let seq = self.entry(entry);
        self.step.effects.push(seq);
        seq
    }

    pub(crate) fn finish(self, next_seq: &mut u64) -> Step {
        *next_seq = self.next_seq;
        self.step
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolEffect {
    ToolCall,
    Interrupted,
    ApprovalRequest,
    ChildRun,
}

impl ToolEffect {
    pub(crate) fn wire_name(self) -> &'static str {
        match self {
            ToolEffect::ToolCall => "tool_call",
            ToolEffect::Interrupted => "tool_interrupted",
            ToolEffect::ApprovalRequest => "approval_request",
            ToolEffect::ChildRun => CHILD_RUN,
        }
    }
}

pub(crate) fn effect_key(tenant: Option<&str>, run_id: &str, seq: u64) -> String {
    match tenant {
        Some(tenant) => format!("{tenant}/{run_id}/{seq}"),
        None => format!("{run_id}/{seq}"),
    }
}
