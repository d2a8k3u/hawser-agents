#![forbid(unsafe_code)]

mod adopt;
pub mod agent_file;
pub mod canonical;
mod closing;
pub mod codec;
mod encoding;
pub mod genai;
pub mod history;
mod journal;
pub mod mcp;
pub mod memory;
pub mod permissions;
pub mod policy;
pub mod protocol;
pub mod redact;
mod run;
pub mod runtime;
pub mod schema;
mod secret_forms;
mod step;
mod tool_check;
pub mod tree;
pub mod workflow;
pub mod yaml;

use canonical::Canonical;
use codec::stream::StreamItem;
use journal::Decisions;
use protocol::{Call, CoreError, Input, Path};
use run::State;
use step::Step;

#[derive(Default)]
pub struct Run {
    state: State,
    mid_step: bool,
}

impl Run {
    pub fn new() -> Run {
        Run::default()
    }

    pub fn handle_json(&mut self, input: &[u8]) -> String {
        answer(self.guarded(|state| handle(state, input)))
    }

    fn guarded(
        &mut self,
        step: impl FnOnce(&mut State) -> Result<String, CoreError>,
    ) -> Result<String, CoreError> {
        if self.mid_step {
            return Err(protocol::unexpected(RUN_PANICKED.to_owned()));
        }
        self.mid_step = true;
        let result = step(&mut self.state);
        self.mid_step = false;
        result
    }
}

const RUN_PANICKED: &str = "the run panicked and accepts no further input";

fn handle(state: &mut State, input: &[u8]) -> Result<String, CoreError> {
    let input = protocol::parse_input(input)?;
    let announces_providers = matches!(input, Input::Start(_) | Input::Resume(_));
    let input = redact::live(state, input)?;
    let accepted = run::validate(state, input)?;
    let step = run::apply(state, accepted, Decisions::NONE);
    Ok(ok_doc(state, &step, announces_providers))
}

pub fn call_json(input: &[u8]) -> String {
    answer(call(input))
}

fn call(input: &[u8]) -> Result<String, CoreError> {
    let ok = match protocol::parse_call(input)? {
        Call::CheckTenant | Call::MemoryItems | Call::MemoryQuery | Call::CheckNamespace => {
            canonical::object(&[])
        }
        Call::McpTools { server, tools } => mcp::normalize_tools(&server, &tools).to_canonical(),
        Call::McpHeaders {
            tool,
            parameters,
            arguments,
        } => mcp::mcp_headers(&tool, &parameters, &arguments, &Path::Root)?,
        Call::LoadAgentFile {
            format,
            text,
            tools,
            mcp_servers,
            memories,
        } => {
            let tools: Vec<&str> = tools.iter().map(String::as_str).collect();
            let mcp_servers: Vec<&str> = mcp_servers.iter().map(String::as_str).collect();
            let memories: Vec<&str> = memories.iter().map(String::as_str).collect();
            let agent_file = agent_file::load(format, &text, &tools, &mcp_servers, &memories)?;
            canonical::object(&[("agent_file", agent_file.as_str())])
        }
    };
    Ok(canonical::object(&[("ok", ok.as_str())]).into())
}

fn answer(result: Result<String, CoreError>) -> String {
    match result {
        Ok(doc) => doc,
        Err(error) => error.to_doc(),
    }
}

fn ok_doc(state: &State, step: &Step, announces_providers: bool) -> String {
    let effects: Vec<Canonical> = step
        .effects
        .iter()
        .map(|&seq| run::effect_json(state, seq))
        .collect();
    let entries: Vec<Canonical> = step
        .entries
        .iter()
        .map(|entry| canonical::string(entry.as_str()))
        .collect();
    let managed = run::is_managed(state);
    let events = managed.then(|| canonical::array_of(&step.events));
    let providers = (managed && announces_providers).then(|| run::providers(state));
    let result = managed.then(|| run::result(state));
    let status = canonical::string(run::status(state).wire_name());
    let stream = (!step.stream.is_empty()).then(|| {
        let items: Vec<Canonical> = step.stream.iter().map(stream_item_json).collect();
        canonical::array_of(&items)
    });
    let ok = canonical::sparse_object(&[
        ("effects", Some(canonical::array_of(&effects).as_str())),
        ("entries", Some(canonical::array_of(&entries).as_str())),
        ("events", events.as_ref().map(Canonical::as_str)),
        ("providers", providers.as_ref().map(Canonical::as_str)),
        ("result", result.as_ref().map(Canonical::as_str)),
        ("status", Some(status.as_str())),
        ("stream", stream.as_ref().map(Canonical::as_str)),
    ]);
    canonical::object(&[("ok", ok.as_str())]).into()
}

fn stream_item_json(item: &StreamItem) -> Canonical {
    match item {
        StreamItem::Text(text) => canonical::object(&[
            ("text", canonical::string(text).as_str()),
            ("type", canonical::string("text_delta").as_str()),
        ]),
        StreamItem::ToolCallStart {
            index,
            call_id,
            name,
        } => canonical::object(&[
            ("call_id", canonical::string(call_id).as_str()),
            ("index", &index.to_string()),
            ("name", canonical::string(name).as_str()),
            ("type", canonical::string("tool_call_start").as_str()),
        ]),
        StreamItem::ToolCallDelta { index, arguments } => canonical::object(&[
            ("arguments", canonical::string(arguments).as_str()),
            ("index", &index.to_string()),
            ("type", canonical::string("tool_call_delta").as_str()),
        ]),
        StreamItem::ToolCallEnd { index } => canonical::object(&[
            ("index", &index.to_string()),
            ("type", canonical::string("tool_call_end").as_str()),
        ]),
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    const START: &str = r#"{"type":"start","run_id":"r1","agent":{"name":"a","model":"gpt-5.5","instructions":"","tools":[],"runtime":{}},"input":"hi"}"#;

    #[test]
    fn run_that_panicked_mid_step_answers_every_later_call_with_an_error() {
        let mut run = Run::new();

        let unwound = catch_unwind(AssertUnwindSafe(|| {
            run.guarded(|_| panic!("invariant violated"))
        }));
        let after = run.handle_json(START.as_bytes());

        assert!(unwound.is_err());
        assert!(
            after.starts_with(r#"{"error":{"kind":"unexpected_input""#),
            "{after}"
        );
    }
}
