use std::collections::BTreeMap;

use crate::canonical::{self, Canonical};
use crate::codec::{self, Provider};
use crate::policy::Footprint;
use crate::protocol::{self, Part, SeedTurn, ToolOutcome};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece {
    Text(String),
    ToolCall {
        id: String,
        name: String,
        arguments: Canonical,
    },
    Opaque {
        provider: Provider,
        value: Canonical,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Message {
    User {
        text: String,
        cached: Cached,
    },
    Assistant {
        parts: Vec<Piece>,
        cached: Cached,
    },
    Tool {
        call_id: String,
        outcome: ToolOutcome,
        cached: Cached,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Cached {
    bytes: u64,
    seq: u64,
}

impl Message {
    pub fn user(text: String, seq: u64) -> Message {
        let cached = Cached::of(&user_neutral(&text), seq);
        Message::User { text, cached }
    }

    pub fn assistant(parts: Vec<Piece>, seq: u64) -> Message {
        let cached = Cached::of(&assistant_neutral(&parts), seq);
        Message::Assistant { parts, cached }
    }

    pub fn tool(call_id: String, outcome: ToolOutcome, seq: u64) -> Message {
        let cached = Cached::of(&tool_neutral(&call_id, &outcome), seq);
        Message::Tool {
            call_id,
            outcome,
            cached,
        }
    }

    pub(crate) fn seeded(turn: SeedTurn, seq: u64) -> Message {
        match turn {
            SeedTurn::User(text) => Message::user(text, seq),
            SeedTurn::Assistant(text) => Message::assistant(vec![Piece::Text(text)], seq),
        }
    }

    pub(crate) fn seed_turn(&self) -> SeedTurn {
        match self {
            Message::User { text, .. } => SeedTurn::User(text.clone()),
            Message::Assistant { parts, .. } => SeedTurn::Assistant(seed_assistant_text(parts)),
            Message::Tool { call_id, .. } => {
                panic!("a handoff seed holds no tool message: {call_id}")
            }
        }
    }

    pub fn neutral(&self) -> Canonical {
        match self {
            Message::User { text, .. } => user_neutral(text),
            Message::Assistant { parts, .. } => assistant_neutral(parts),
            Message::Tool {
                call_id, outcome, ..
            } => tool_neutral(call_id, outcome),
        }
    }

    pub fn bytes(&self) -> u64 {
        self.cached().bytes
    }

    pub fn seq(&self) -> u64 {
        self.cached().seq
    }

    fn cached(&self) -> &Cached {
        match self {
            Message::User { cached, .. }
            | Message::Assistant { cached, .. }
            | Message::Tool { cached, .. } => cached,
        }
    }
}

#[derive(Debug, Default)]
pub struct History {
    messages: Vec<Message>,
    bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dropped {
    pub messages: u64,
    pub from_seq: u64,
    pub to_seq: u64,
}

impl History {
    pub fn push(&mut self, message: Message) {
        self.bytes += message.bytes();
        self.messages.push(message);
    }

    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn trim_shape(&self) -> TrimShape {
        let starts: Vec<usize> = self.group_starts().collect();
        let (Some(&first_start), Some(&latest_start)) = (starts.first(), starts.last()) else {
            return TrimShape {
                kept: footprint(&self.messages),
                droppable: Vec::new(),
            };
        };
        TrimShape {
            kept: footprint(&self.messages[..first_start])
                + footprint(&self.messages[latest_start..]),
            droppable: starts
                .windows(2)
                .map(|bounds| footprint(&self.messages[bounds[0]..bounds[1]]))
                .collect(),
        }
    }

    pub fn trim_oldest_groups(&mut self, groups: usize) -> Option<Dropped> {
        let dropped = (groups > 0).then(|| self.drop_oldest_groups(groups));
        self.strip_opaque_parts();
        dropped
    }

    pub fn recorded_trim(
        &self,
        dropped: u64,
        from_seq: Option<u64>,
        to_seq: Option<u64>,
    ) -> Option<usize> {
        if dropped == 0 {
            return (from_seq.is_none() && to_seq.is_none()).then_some(0);
        }
        let mut later_starts = self.group_starts();
        let first = later_starts.next()?;
        let end = first.checked_add(usize::try_from(dropped).ok()?)?;
        let groups = later_starts.position(|start| start == end)? + 1;
        let oldest = self.messages.get(first..end)?;
        let spans_recorded_seqs = oldest.first().map(Message::seq) == from_seq
            && oldest.last().map(Message::seq) == to_seq;
        spans_recorded_seqs.then_some(groups)
    }

    fn drop_oldest_groups(&mut self, groups: usize) -> Dropped {
        let starts: Vec<usize> = self.group_starts().collect();
        let first = starts[0];
        let end = *starts
            .get(groups)
            .expect("the latest group is never dropped");
        let dropped: Vec<Message> = self.messages.drain(first..end).collect();
        let (Some(first), Some(last)) = (dropped.first(), dropped.last()) else {
            panic!("dropping at least one group drops at least one message");
        };
        Dropped {
            messages: dropped.len() as u64,
            from_seq: first.seq(),
            to_seq: last.seq(),
        }
    }

    fn strip_opaque_parts(&mut self) {
        for message in &mut self.messages {
            if let Message::Assistant { parts, cached } = message
                && parts.iter().any(Piece::is_opaque)
            {
                *message = Message::assistant(without_opaque(parts), cached.seq);
            }
        }
        self.bytes = self.messages.iter().map(Message::bytes).sum();
    }

    fn group_starts(&self) -> impl Iterator<Item = usize> + '_ {
        self.messages
            .iter()
            .enumerate()
            .skip(FIRST_GROUP_INDEX)
            .filter(|(_, message)| matches!(message, Message::Assistant { .. }))
            .map(|(index, _)| index)
    }
}

const FIRST_GROUP_INDEX: usize = 1;

const SEED_LINE_SEPARATOR: &str = "\n";

pub fn handoff_seed(messages: &[Message]) -> Vec<Message> {
    let mut called: BTreeMap<&str, &str> = BTreeMap::new();
    messages
        .iter()
        .map(|message| match message {
            Message::User { text, cached } => Message::user(text.clone(), cached.seq),
            Message::Assistant { parts, cached } => {
                called = parts.iter().filter_map(Piece::call_id_and_name).collect();
                Message::assistant(vec![Piece::Text(seed_assistant_text(parts))], cached.seq)
            }
            Message::Tool {
                call_id,
                outcome,
                cached,
            } => {
                let name = called
                    .get(call_id.as_str())
                    .unwrap_or_else(|| panic!("tool result {call_id} follows its call"));
                Message::user(seed_returned_line(name, outcome), cached.seq)
            }
        })
        .collect()
}

fn seed_assistant_text(parts: &[Piece]) -> String {
    let lines: Vec<String> = parts
        .iter()
        .filter_map(|piece| match piece {
            Piece::Text(text) if text.is_empty() => None,
            Piece::Text(text) => Some(text.clone()),
            Piece::ToolCall {
                name, arguments, ..
            } => Some(format!(
                "tool {} called with {}",
                seed_tool_name(name),
                arguments.as_str()
            )),
            Piece::Opaque { .. } => None,
        })
        .collect();
    lines.join(SEED_LINE_SEPARATOR)
}

fn seed_returned_line(name: &str, outcome: &ToolOutcome) -> String {
    let text = match outcome {
        ToolOutcome::Output(output) => codec::text_of(output),
        ToolOutcome::Error { message } => message.clone(),
    };
    format!(
        "tool {} returned {}",
        seed_tool_name(name),
        canonical::string(&text).as_str()
    )
}

fn seed_tool_name(name: &str) -> String {
    if protocol::TOOL_NAME_TOKEN.accepts(name) {
        name.to_owned()
    } else {
        canonical::string(name).as_str().to_owned()
    }
}

#[derive(Debug)]
pub struct TrimShape {
    pub kept: Footprint,
    pub droppable: Vec<Footprint>,
}

fn footprint(messages: &[Message]) -> Footprint {
    messages
        .iter()
        .map(Message::footprint)
        .fold(Footprint::plain(0), |sum, message| sum + message)
}

impl Message {
    fn footprint(&self) -> Footprint {
        match self {
            Message::Assistant { parts, .. } if parts.iter().any(Piece::is_opaque) => Footprint {
                whole: self.bytes(),
                without_opaque: assistant_neutral(&without_opaque(parts)).as_str().len() as u64,
            },
            _ => Footprint::plain(self.bytes()),
        }
    }
}

fn without_opaque(parts: &[Piece]) -> Vec<Piece> {
    parts
        .iter()
        .filter(|piece| !piece.is_opaque())
        .cloned()
        .collect()
}

impl Cached {
    fn of(neutral: &Canonical, seq: u64) -> Cached {
        Cached {
            bytes: neutral.as_str().len() as u64,
            seq,
        }
    }
}

fn user_neutral(text: &str) -> Canonical {
    canonical::object(&[
        (
            "content",
            canonical::array(&[text_part(text).as_str()]).as_str(),
        ),
        ("role", canonical::string("user").as_str()),
    ])
}

pub fn content_json(parts: &[Piece]) -> Canonical {
    let pieces: Vec<Canonical> = parts.iter().map(Piece::neutral).collect();
    let pieces: Vec<&str> = pieces.iter().map(Canonical::as_str).collect();
    canonical::array(&pieces)
}

fn assistant_neutral(parts: &[Piece]) -> Canonical {
    canonical::object(&[
        ("content", content_json(parts).as_str()),
        ("role", canonical::string("assistant").as_str()),
    ])
}

fn tool_neutral(call_id: &str, outcome: &ToolOutcome) -> Canonical {
    let call_id = canonical::string(call_id);
    let role = canonical::string("tool");
    match outcome {
        ToolOutcome::Output(output) => canonical::object(&[
            ("call_id", call_id.as_str()),
            ("output", output.as_str()),
            ("role", role.as_str()),
        ]),
        ToolOutcome::Error { message } => canonical::object(&[
            ("call_id", call_id.as_str()),
            ("error", canonical::string(message).as_str()),
            ("role", role.as_str()),
        ]),
    }
}

const PART_DEPTH_IN_ENTRY: usize = 4;

pub(crate) fn is_recordable(parts: &[Piece]) -> bool {
    let call_ids = parts
        .iter()
        .enumerate()
        .filter_map(|(index, piece)| Some((index, piece.call_id_and_name()?.0)));
    protocol::first_unusable_call_id(call_ids).is_none()
        && parts
            .iter()
            .all(|piece| PART_DEPTH_IN_ENTRY + piece.depth() <= protocol::PARSED_DEPTH_MAX)
}

impl Piece {
    fn is_opaque(&self) -> bool {
        matches!(self, Piece::Opaque { .. })
    }

    fn depth(&self) -> usize {
        match self {
            Piece::Text(_) => 0,
            Piece::ToolCall { arguments, .. } => arguments.depth(),
            Piece::Opaque { value, .. } => value.depth(),
        }
    }

    fn call_id_and_name(&self) -> Option<(&str, &str)> {
        match self {
            Piece::ToolCall { id, name, .. } => Some((id.as_str(), name.as_str())),
            Piece::Text(_) | Piece::Opaque { .. } => None,
        }
    }

    fn neutral(&self) -> Canonical {
        match self {
            Piece::Text(text) => text_part(text),
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => canonical::object(&[
                ("arguments", arguments.as_str()),
                ("id", canonical::string(id).as_str()),
                ("name", canonical::string(name).as_str()),
                ("type", canonical::string("tool_call").as_str()),
            ]),
            Piece::Opaque { provider, value } => canonical::object(&[
                ("provider", canonical::string(provider.wire_name()).as_str()),
                ("type", canonical::string("opaque").as_str()),
                ("value", value.as_str()),
            ]),
        }
    }
}

impl From<Part> for Piece {
    fn from(part: Part) -> Piece {
        match part {
            Part::Text { text } => Piece::Text(text),
            Part::ToolCall {
                id,
                name,
                arguments,
            } => Piece::ToolCall {
                id,
                name,
                arguments,
            },
            Part::Opaque { provider, value } => Piece::Opaque { provider, value },
        }
    }
}

impl From<Piece> for Part {
    fn from(piece: Piece) -> Part {
        match piece {
            Piece::Text(text) => Part::Text { text },
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => Part::ToolCall {
                id,
                name,
                arguments,
            },
            Piece::Opaque { provider, value } => Part::Opaque { provider, value },
        }
    }
}

fn text_part(text: &str) -> Canonical {
    canonical::object(&[
        ("text", canonical::string(text).as_str()),
        ("type", canonical::string("text").as_str()),
    ])
}
