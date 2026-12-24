use crate::canonical::{self, Canonical};
use crate::history::{Message, Piece};
use crate::protocol::{ToolOutcome, ToolSpec};

pub fn input_messages(messages: &[Message]) -> Canonical {
    let messages: Vec<Canonical> = messages.iter().map(chat_message).collect();
    canonical::array_of(&messages)
}

pub fn output_messages(parts: &[Piece]) -> Canonical {
    canonical::array_of(&[assistant_message(parts)])
}

pub fn tool_definitions(tools: &[&ToolSpec]) -> Canonical {
    let definitions: Vec<Canonical> = tools.iter().map(|tool| tool_definition(tool)).collect();
    canonical::array_of(&definitions)
}

fn chat_message(message: &Message) -> Canonical {
    match message {
        Message::User { text, .. } => message_of("user", &[text_part(text)]),
        Message::Assistant { parts, .. } => assistant_message(parts),
        Message::Tool {
            call_id, outcome, ..
        } => message_of("tool", &[tool_call_response(call_id, outcome)]),
    }
}

fn assistant_message(parts: &[Piece]) -> Canonical {
    let parts: Vec<Canonical> = parts.iter().filter_map(part).collect();
    message_of("assistant", &parts)
}

fn message_of(role: &str, parts: &[Canonical]) -> Canonical {
    canonical::object(&[
        ("parts", canonical::array_of(parts).as_str()),
        ("role", canonical::string(role).as_str()),
    ])
}

fn part(piece: &Piece) -> Option<Canonical> {
    match piece {
        Piece::Text(text) => Some(text_part(text)),
        Piece::ToolCall {
            id,
            name,
            arguments,
        } => Some(canonical::object(&[
            ("arguments", arguments.as_str()),
            ("id", canonical::string(id).as_str()),
            ("name", canonical::string(name).as_str()),
            ("type", canonical::string("tool_call").as_str()),
        ])),
        Piece::Opaque { .. } => None,
    }
}

fn text_part(text: &str) -> Canonical {
    canonical::object(&[
        ("content", canonical::string(text).as_str()),
        ("type", canonical::string("text").as_str()),
    ])
}

fn tool_call_response(call_id: &str, outcome: &ToolOutcome) -> Canonical {
    let error;
    let response = match outcome {
        ToolOutcome::Output(output) => output,
        ToolOutcome::Error { message } => {
            error = canonical::object(&[("error", canonical::string(message).as_str())]);
            &error
        }
    };
    canonical::object(&[
        ("id", canonical::string(call_id).as_str()),
        ("response", response.as_str()),
        ("type", canonical::string("tool_call_response").as_str()),
    ])
}

fn tool_definition(tool: &ToolSpec) -> Canonical {
    canonical::object(&[
        ("description", canonical::string(&tool.description).as_str()),
        ("name", canonical::string(&tool.name).as_str()),
        ("parameters", tool.parameters.as_str()),
        ("type", canonical::string("function").as_str()),
    ])
}
