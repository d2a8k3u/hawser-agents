use std::borrow::Cow;
use std::fmt;

use serde_json::Value;

use crate::canonical::{self, Canonical};
use crate::history::{self, Piece};
use crate::mcp;
use crate::protocol::{
    Agent, Approval, ChildOutcome, ChildResult, Close, CoreError, Input, ModelReply, ModelResult,
    Part, Path, RedactionFailed, Route, SeedTurn, Start, StartBody, ToolOutcome, ToolResult,
    ToolSpec, check_actor,
};
use crate::run::State;

const WORD_BITS: usize = u64::BITS as usize;
const BYTE_VALUES: usize = 1 << u8::BITS;
const PAIR_WORDS: usize = BYTE_VALUES * BYTE_VALUES / WORD_BITS;
const BYTE_WORDS: usize = BYTE_VALUES / WORD_BITS;
const JSON_ESCAPED_BELOW: u8 = 0x20;
const PLACEHOLDER_OPEN: &str = "[REDACTED:";
const PLACEHOLDER_CLOSE: char = ']';
const WILDCARD: &str = "*";
const PAST_THE_END: &str = "-";

#[derive(Default)]
pub struct Secrets {
    decoded: Matcher,
    json_encoded: Option<Matcher>,
}

#[derive(Default)]
struct Matcher {
    patterns: Vec<Pattern>,
    first_pairs: Vec<u64>,
    first_bytes: [u64; BYTE_WORDS],
}

struct Pattern {
    value: String,
    name: String,
    longest_shorter_prefix: Option<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tail {
    Complete,
    Open,
}

struct Rewritten<'t> {
    text: Cow<'t, str>,
    consumed: usize,
}

impl Secrets {
    pub fn new(named_values: Vec<(String, String)>) -> Secrets {
        let json_encoded = named_values
            .iter()
            .any(|(_, value)| value.bytes().any(is_json_escaped))
            .then(|| json_encoded_matcher(&named_values));
        Secrets {
            decoded: Matcher::new(named_values),
            json_encoded,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.decoded.patterns.is_empty()
    }

    fn may_be_in_json(&self, json: &str) -> bool {
        let matcher = self.json_encoded.as_ref().unwrap_or(&self.decoded);
        matches!(matcher.rewrite(json, Tail::Complete).text, Cow::Owned(_))
    }
}

fn is_json_escaped(byte: u8) -> bool {
    byte == b'"' || byte == b'\\' || byte < JSON_ESCAPED_BELOW
}

fn json_encoded_matcher(named_values: &[(String, String)]) -> Matcher {
    let unnamed_encoded = named_values
        .iter()
        .map(|(_, value)| {
            let quoted = canonical::string(value);
            let quoted = quoted.as_str();
            (String::new(), quoted[1..quoted.len() - 1].to_owned())
        })
        .collect();
    Matcher::new(unnamed_encoded)
}

impl Matcher {
    fn new(mut named_values: Vec<(String, String)>) -> Matcher {
        named_values.retain(|(_, value)| !value.is_empty());
        named_values.sort_unstable_by(|(left_name, left), (right_name, right)| {
            left.cmp(right).then_with(|| left_name.cmp(right_name))
        });
        named_values.dedup_by(|(_, later), (_, kept)| later == kept);
        if named_values.is_empty() {
            return Matcher::default();
        }
        let mut matcher = Matcher {
            patterns: Vec::with_capacity(named_values.len()),
            first_pairs: vec![0; PAIR_WORDS],
            first_bytes: [0; BYTE_WORDS],
        };
        for (name, value) in named_values {
            matcher.add(name, value);
        }
        matcher
    }

    fn add(&mut self, name: String, value: String) {
        let mut shorter = self.patterns.len().checked_sub(1);
        while let Some(index) = shorter {
            let earlier = &self.patterns[index];
            if value.starts_with(&earlier.value) {
                break;
            }
            shorter = earlier.longest_shorter_prefix;
        }
        let bytes = value.as_bytes();
        let first = bytes[0];
        set_bit(&mut self.first_bytes, usize::from(first));
        match bytes.get(1) {
            Some(&second) => set_bit(&mut self.first_pairs, pair_index(first, second)),
            None => (0..=u8::MAX)
                .for_each(|second| set_bit(&mut self.first_pairs, pair_index(first, second))),
        }
        self.patterns.push(Pattern {
            value,
            name,
            longest_shorter_prefix: shorter,
        });
    }

    fn rewrite<'t>(&self, text: &'t str, tail: Tail) -> Rewritten<'t> {
        let mut consumed = text.len();
        if self.patterns.is_empty() {
            return Rewritten {
                text: Cow::Borrowed(text),
                consumed,
            };
        }
        let bytes = text.as_bytes();
        let mut output = String::new();
        let mut copied = 0;
        let mut from = 0;
        while let Some(start) = self.next_candidate(bytes, from) {
            let rest = &bytes[start..];
            let after = self
                .patterns
                .partition_point(|pattern| pattern.value.as_bytes() <= rest);
            if tail == Tail::Open && self.may_grow_into_pattern(after, rest) {
                consumed = start;
                break;
            }
            match self.longest_prefix(after, rest) {
                Some(pattern) => {
                    output.push_str(&text[copied..start]);
                    output.push_str(PLACEHOLDER_OPEN);
                    output.push_str(&pattern.name);
                    output.push(PLACEHOLDER_CLOSE);
                    from = start + pattern.value.len();
                    copied = from;
                }
                None => from = start + 1,
            }
        }
        if copied == 0 {
            return Rewritten {
                text: Cow::Borrowed(&text[..consumed]),
                consumed,
            };
        }
        output.push_str(&text[copied..consumed]);
        Rewritten {
            text: Cow::Owned(output),
            consumed,
        }
    }

    fn next_candidate(&self, bytes: &[u8], from: usize) -> Option<usize> {
        let pair_start = bytes[from..]
            .windows(2)
            .position(|pair| bit(&self.first_pairs, pair_index(pair[0], pair[1])));
        if let Some(offset) = pair_start {
            return Some(from + offset);
        }
        let last = bytes.len().checked_sub(1).filter(|&last| last >= from)?;
        bit(&self.first_bytes, usize::from(bytes[last])).then_some(last)
    }

    fn may_grow_into_pattern(&self, after: usize, rest: &[u8]) -> bool {
        self.patterns
            .get(after)
            .is_some_and(|longer| longer.value.as_bytes().starts_with(rest))
    }

    fn longest_prefix(&self, after: usize, rest: &[u8]) -> Option<&Pattern> {
        let mut candidate = after.checked_sub(1);
        while let Some(index) = candidate {
            let pattern = &self.patterns[index];
            if rest.starts_with(pattern.value.as_bytes()) {
                return Some(pattern);
            }
            candidate = pattern.longest_shorter_prefix;
        }
        None
    }
}

fn pair_index(first: u8, second: u8) -> usize {
    usize::from(first) << u8::BITS | usize::from(second)
}

fn bit(words: &[u64], index: usize) -> bool {
    words[index / WORD_BITS] >> (index % WORD_BITS) & 1 == 1
}

fn set_bit(words: &mut [u64], index: usize) {
    words[index / WORD_BITS] |= 1 << (index % WORD_BITS);
}

pub fn redact_text<'t>(secrets: &Secrets, text: &'t str) -> Cow<'t, str> {
    secrets.decoded.rewrite(text, Tail::Complete).text
}

pub(crate) fn redact_string(secrets: &Secrets, text: String) -> String {
    let redacted = match redact_text(secrets, &text) {
        Cow::Borrowed(_) => None,
        Cow::Owned(redacted) => Some(redacted),
    };
    redacted.unwrap_or(text)
}

#[derive(Default)]
pub struct StreamRedactor {
    pending: String,
}

impl StreamRedactor {
    pub fn push(&mut self, secrets: &Secrets, text: &str) -> String {
        self.pending.push_str(text);
        let rewritten = secrets.decoded.rewrite(&self.pending, Tail::Open);
        let consumed = rewritten.consumed;
        let output = rewritten.text.into_owned();
        self.pending.drain(..consumed);
        output
    }

    pub fn finish(self, secrets: &Secrets) -> String {
        redact_string(secrets, self.pending)
    }
}

pub fn redact_parts(secrets: &Secrets, parts: Vec<Piece>) -> Vec<Piece> {
    parts
        .into_iter()
        .map(|piece| match piece {
            Piece::Text(text) => Piece::Text(redact_string(secrets, text)),
            Piece::ToolCall {
                id,
                name,
                arguments,
            } => Piece::ToolCall {
                id: redact_string(secrets, id),
                name: redact_string(secrets, name),
                arguments: redact_json(secrets, arguments),
            },
            Piece::Opaque { provider, value } => Piece::Opaque {
                provider,
                value: redact_json(secrets, value),
            },
        })
        .collect()
}

pub(crate) fn redact_json(secrets: &Secrets, json: Canonical) -> Canonical {
    if !secrets.may_be_in_json(json.as_str()) {
        return json;
    }
    canonical::encode(&redact_value(secrets, json.to_value()))
}

fn redact_value(secrets: &Secrets, value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(redact_string(secrets, text)),
        Value::Array(items) => items
            .into_iter()
            .map(|item| redact_value(secrets, item))
            .collect(),
        Value::Object(members) => members
            .into_iter()
            .map(|(key, member)| (redact_string(secrets, key), redact_value(secrets, member)))
            .collect(),
        scalar => redact_scalar(secrets, scalar),
    }
}

fn redact_scalar(secrets: &Secrets, scalar: Value) -> Value {
    match redact_text(secrets, canonical::encode(&scalar).as_str()) {
        Cow::Owned(redacted) => Value::String(redacted),
        Cow::Borrowed(_) => scalar,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pointer(Vec<Segment>);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Key(String),
    Any,
}

impl Pointer {
    pub fn parse(text: &str) -> Option<Pointer> {
        if text.is_empty() {
            return Some(Pointer(Vec::new()));
        }
        text.strip_prefix('/')?
            .split('/')
            .map(Segment::parse)
            .collect::<Option<Vec<Segment>>>()
            .map(Pointer)
    }

    pub fn of_keys(keys: &[&str]) -> Pointer {
        Pointer(
            keys.iter()
                .map(|&key| Segment::Key(key.to_owned()))
                .collect(),
        )
    }

    pub fn has_wildcard(&self) -> bool {
        self.0.contains(&Segment::Any)
    }

    pub(crate) fn tokens(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|segment| match segment {
            Segment::Key(key) => key.as_str(),
            Segment::Any => WILDCARD,
        })
    }
}

impl Segment {
    fn parse(token: &str) -> Option<Segment> {
        if token == WILDCARD {
            return Some(Segment::Any);
        }
        let mut key = String::with_capacity(token.len());
        let mut characters = token.chars();
        while let Some(character) = characters.next() {
            key.push(match character {
                '~' => match characters.next()? {
                    '0' => '~',
                    '1' => '/',
                    _ => return None,
                },
                literal => literal,
            });
        }
        Some(Segment::Key(key))
    }
}

impl fmt::Display for Pointer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for segment in &self.0 {
            match segment {
                Segment::Any => write!(formatter, "/{WILDCARD}")?,
                Segment::Key(key) => {
                    write!(formatter, "/{}", key.replace('~', "~0").replace('/', "~1"))?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct MarkError {
    pub pointer: Pointer,
}

pub(crate) struct OffPath;

pub fn redact_output(
    output: &Value,
    marks: &[Pointer],
    secrets: &Secrets,
) -> Result<Value, MarkError> {
    let Some(first) = marks.first() else {
        return Ok(redact_value(secrets, output.clone()));
    };
    let mut marked = match output {
        Value::String(json) => serde_json::from_str(json).map_err(|_| MarkError {
            pointer: first.clone(),
        })?,
        structured => structured.clone(),
    };
    let mut deepest_first: Vec<&Pointer> = marks.iter().collect();
    deepest_first.sort_by_key(|pointer| std::cmp::Reverse(pointer.0.len()));
    for pointer in deepest_first {
        let placeholder = format!("{PLACEHOLDER_OPEN}{pointer}{PLACEHOLDER_CLOSE}");
        mark(&mut marked, &pointer.0, &placeholder).map_err(|OffPath| MarkError {
            pointer: pointer.clone(),
        })?;
    }
    let redacted = redact_value(secrets, marked);
    Ok(match output {
        Value::String(_) => Value::String(canonical::encode(&redacted).into()),
        _ => redacted,
    })
}

fn mark(value: &mut Value, path: &[Segment], placeholder: &str) -> Result<(), OffPath> {
    let Some((segment, deeper)) = path.split_first() else {
        *value = Value::String(placeholder.to_owned());
        return Ok(());
    };
    match (value, segment) {
        (Value::Object(members), Segment::Key(key)) => match members.get_mut(key) {
            Some(member) => mark(member, deeper, placeholder),
            None => Ok(()),
        },
        (Value::Object(members), Segment::Any) => members
            .values_mut()
            .try_for_each(|member| mark(member, deeper, placeholder)),
        (Value::Array(items), Segment::Any) => items
            .iter_mut()
            .try_for_each(|item| mark(item, deeper, placeholder)),
        (Value::Array(items), Segment::Key(token)) => {
            match array_index(token)?.and_then(|index| items.get_mut(index)) {
                Some(item) => mark(item, deeper, placeholder),
                None => Ok(()),
            }
        }
        _ => Err(OffPath),
    }
}

pub(crate) fn array_index(token: &str) -> Result<Option<usize>, OffPath> {
    if token == PAST_THE_END {
        return Ok(None);
    }
    let digits = !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_digit());
    let leading_zero = token.len() > 1 && token.starts_with('0');
    if digits && !leading_zero {
        Ok(token.parse().ok())
    } else {
        Err(OffPath)
    }
}

pub(crate) fn live(state: &State, input: Input) -> Result<Input, CoreError> {
    let Some(secrets) = state.secrets() else {
        return Ok(input);
    };
    match input {
        Input::ToolResult(result) => Ok(live_tool_result(
            secrets,
            state.marks(result.effect),
            result,
        )),
        Input::Approval(approval) => Ok(Input::Approval(Approval {
            reason: approval.reason.map(|reason| redact_string(secrets, reason)),
            actor: live_actor(secrets, approval.actor)?,
            ..approval
        })),
        Input::Close(close) => Ok(Input::Close(Close {
            actor: live_actor(secrets, close.actor)?,
        })),
        Input::ChildResult(result) => Ok(Input::ChildResult(ChildResult {
            effect: result.effect,
            outcome: live_child_outcome(secrets, result.outcome),
        })),
        Input::ModelResult(result) => Ok(Input::ModelResult(live_model_result(secrets, result))),
        Input::ModelReply(reply) => Ok(Input::ModelReply(ModelReply {
            result: live_model_result(secrets, reply.result),
            ..reply
        })),
        unredacted @ (Input::Start(_)
        | Input::Resume(_)
        | Input::ModelHttp(_)
        | Input::ModelStream(_)
        | Input::ModelStreamEnd(_)
        | Input::ModelFailure(_)
        | Input::Continue
        | Input::RedactionFailed(_)
        | Input::ChildCreated(_)) => Ok(unredacted),
    }
}

pub(crate) fn live_start(secrets: &Secrets, mut start: Start) -> Result<Start, CoreError> {
    if secrets.is_empty() {
        return Ok(start);
    }
    let root = Path::Root;
    match &mut start.body {
        StartBody::Agent(body) => {
            body.input = redact_string(secrets, std::mem::take(&mut body.input));
            body.seed = body.seed.take().map(|seed| {
                seed.into_iter()
                    .map(|turn| match turn {
                        SeedTurn::User(text) => SeedTurn::User(redact_string(secrets, text)),
                        SeedTurn::Assistant(text) => {
                            SeedTurn::Assistant(redact_string(secrets, text))
                        }
                    })
                    .collect()
            });
            let agent_path = root.key("agent");
            let mut journaled_agent = Journaled::new(&body.agent_json);
            redact_agent(
                secrets,
                &mut body.agent,
                &agent_path,
                &mut journaled_agent,
                None,
            )?;
            if let Some(agent_json) = journaled_agent.edited() {
                body.agent_json = agent_json;
            }
        }
        StartBody::Workflow(body) => {
            body.input = redact_json(secrets, body.input.clone());
            let mut journaled_tools = Journaled::new(&body.tools_json);
            let redacted = redact_tool_descriptions(secrets, &mut body.tools, &root.key("tools"))?;
            for (index, description) in redacted {
                journaled_tools.member(None)[index]["description"] = Value::String(description);
            }
            if let Some(tools_json) = journaled_tools.edited() {
                body.tools_json = tools_json;
            }
        }
    }
    let Some(agents_json) = &start.agents_json else {
        return Ok(start);
    };
    let agents_path = root.key("agents");
    let mut journaled_agents = Journaled::new(agents_json);
    for (name, agent) in &mut start.agents {
        let agent_path = agents_path.key(name);
        redact_agent(
            secrets,
            agent,
            &agent_path,
            &mut journaled_agents,
            Some(name),
        )?;
    }
    if let Some(agents_json) = journaled_agents.edited() {
        start.agents_json = Some(agents_json);
    }
    Ok(start)
}

struct Journaled<'c> {
    source: &'c Canonical,
    edited: Option<Value>,
}

impl<'c> Journaled<'c> {
    fn new(source: &'c Canonical) -> Journaled<'c> {
        Journaled {
            source,
            edited: None,
        }
    }

    fn member(&mut self, name: Option<&str>) -> &mut Value {
        let value = self.edited.get_or_insert_with(|| self.source.to_value());
        match name {
            Some(name) => &mut value[name],
            None => value,
        }
    }

    fn edited(self) -> Option<Canonical> {
        self.edited.as_ref().map(canonical::encode)
    }
}

fn redact_agent(
    secrets: &Secrets,
    agent: &mut Agent,
    path: &Path,
    journaled: &mut Journaled,
    member: Option<&str>,
) -> Result<(), CoreError> {
    if let Cow::Owned(instructions) = redact_text(secrets, &agent.instructions) {
        journaled.member(member)["instructions"] = Value::String(instructions.clone());
        agent.instructions = instructions;
    }
    let redacted = redact_tool_descriptions(secrets, &mut agent.tools, &path.key("tools"))?;
    for (index, description) in redacted {
        journaled.member(member)["tools"][index]["description"] = Value::String(description);
    }
    for (index, as_tool) in agent.as_tools.iter_mut().enumerate() {
        if let Cow::Owned(description) = redact_text(secrets, &as_tool.description) {
            journaled.member(member)["as_tools"][index]["description"] =
                Value::String(description.clone());
            as_tool.description = description;
        }
    }
    Ok(())
}

fn redact_tool_descriptions(
    secrets: &Secrets,
    tools: &mut [ToolSpec],
    tools_path: &Path,
) -> Result<Vec<(usize, String)>, CoreError> {
    let mut journaled_as_listed = Vec::new();
    for (index, tool) in tools.iter_mut().enumerate() {
        let Cow::Owned(description) = redact_text(secrets, &tool.description) else {
            continue;
        };
        if matches!(tool.route, Route::Mcp(_)) {
            mcp::check_description(&description, &tools_path.index(index).key("description"))?;
        }
        let listed_in_tools = matches!(tool.route, Route::Host | Route::Mcp(_));
        if listed_in_tools {
            journaled_as_listed.push((index, description.clone()));
        }
        tool.description = description;
    }
    Ok(journaled_as_listed)
}

fn live_tool_result(secrets: &Secrets, marks: &[Pointer], result: ToolResult) -> Input {
    let outcome = match result.outcome {
        ToolOutcome::Error { message } => ToolOutcome::Error {
            message: redact_string(secrets, message),
        },
        ToolOutcome::Output(output) if marks.is_empty() => {
            ToolOutcome::Output(redact_json(secrets, output))
        }
        ToolOutcome::Output(output) => match redact_output(&output.to_value(), marks, secrets) {
            Ok(redacted) => ToolOutcome::Output(canonical::encode(&redacted)),
            Err(failed) => {
                return Input::RedactionFailed(RedactionFailed {
                    effect: result.effect,
                    pointer: failed.pointer.to_string(),
                });
            }
        },
    };
    Input::ToolResult(ToolResult {
        effect: result.effect,
        outcome,
    })
}

fn live_child_outcome(secrets: &Secrets, outcome: ChildOutcome) -> ChildOutcome {
    match outcome {
        ChildOutcome::Completed {
            output,
            spent,
            handed_off_to,
        } => ChildOutcome::Completed {
            output: redact_string(secrets, output),
            spent,
            handed_off_to,
        },
        ChildOutcome::Stopped {
            code,
            spent,
            handed_off_to,
        } => ChildOutcome::Stopped {
            code: redact_string(secrets, code),
            spent,
            handed_off_to,
        },
        ChildOutcome::Refused { code } => ChildOutcome::Refused {
            code: redact_string(secrets, code),
        },
        suspended @ ChildOutcome::Suspended { .. } => suspended,
    }
}

fn live_actor(secrets: &Secrets, actor: Option<String>) -> Result<Option<String>, CoreError> {
    let Some(actor) = actor else {
        return Ok(None);
    };
    let redacted = redact_string(secrets, actor);
    check_actor(&redacted, &Path::Root.key("actor"))?;
    Ok(Some(redacted))
}

fn live_model_result(secrets: &Secrets, result: ModelResult) -> ModelResult {
    if secrets.is_empty() {
        return result;
    }
    let pieces: Vec<Piece> = result.parts.into_iter().map(Piece::from).collect();
    let pieces = redact_parts(secrets, pieces);
    ModelResult {
        effect: result.effect,
        content_json: history::content_json(&pieces),
        parts: pieces.into_iter().map(Part::from).collect(),
    }
}
