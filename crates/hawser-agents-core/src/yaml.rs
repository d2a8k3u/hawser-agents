use std::collections::BTreeMap;
use std::ops::Sub;
use std::rc::Rc;

use saphyr_parser::{Event, Parser, ScalarStyle, ScanError, Tag};
use serde_json::{Map, Value};

use crate::protocol::{CoreError, DUPLICATE_KEY, Path, invalid_input};
use crate::runtime::check_depth;

const MAX_ALIASES: usize = 1_000;
const MAX_EXPANDED_NODES: usize = 100_000;
const MAX_EXPANDED_SCALAR_BYTES: usize = 1024 * 1024;
const CORE_SCHEMA_HANDLE: &str = "tag:yaml.org,2002:";
const SEQUENCE_TAG: &str = "seq";
const MAPPING_TAG: &str = "map";
const ONE_DOCUMENT: &str = "must hold exactly one YAML document";
const UNSUPPORTED_TAG: &str = "unsupported tag";
const OUTSIDE_TAG: &str = "does not match its tag";
const NOT_FINITE: &str = "must be a finite number";
const INTEGER_RANGE: &str = "must fit in 64 bits";
const KEY_NOT_STRING: &str = "mapping keys must be strings";
const UNFINISHED_ANCHOR: &str = "alias refers to an unfinished node";
const NULL_WORDS: [&str; 5] = ["", "~", "null", "Null", "NULL"];
const TRUE_WORDS: [&str; 3] = ["true", "True", "TRUE"];
const FALSE_WORDS: [&str; 3] = ["false", "False", "FALSE"];
const INFINITY_WORDS: [&str; 3] = [".inf", ".Inf", ".INF"];
const NAN_WORDS: [&str; 3] = [".nan", ".NaN", ".NAN"];
const OCTAL_PREFIX: &str = "0o";
const HEX_PREFIX: &str = "0x";
const SIGNS: [char; 2] = ['-', '+'];
const EXPONENT_MARKS: [char; 2] = ['e', 'E'];

pub fn parse(text: &str) -> Result<Value, CoreError> {
    let mut builder = Builder::default();
    let mut documents = 0;
    for event in Parser::new_from_str(text) {
        let (event, _) = event.map_err(scan_error)?;
        match event {
            Event::DocumentStart(_) => {
                documents += 1;
                if documents > 1 {
                    return Err(invalid_input(&Path::Root, ONE_DOCUMENT));
                }
            }
            Event::Scalar(scalar, style, anchor, tag) => {
                builder.scalar(&scalar, style, anchor, tag.as_deref())?;
            }
            Event::SequenceStart(anchor, tag) => {
                builder.open(Content::Sequence(Vec::new()), anchor, tag.as_deref())?;
            }
            Event::MappingStart(anchor, tag) => {
                let mapping = Content::Mapping {
                    members: BTreeMap::new(),
                    key: None,
                };
                builder.open(mapping, anchor, tag.as_deref())?;
            }
            Event::SequenceEnd | Event::MappingEnd => builder.close()?,
            Event::Alias(anchor) => builder.alias(anchor)?,
            Event::Nothing | Event::StreamStart | Event::StreamEnd | Event::DocumentEnd => {}
        }
    }
    builder
        .root
        .map(|root| root.to_value())
        .ok_or_else(|| invalid_input(&Path::Root, ONE_DOCUMENT))
}

fn scan_error(error: ScanError) -> CoreError {
    invalid_input(&Path::Root, &error.to_string())
}

enum Node {
    Scalar(Value),
    Sequence(Vec<Rc<Node>>),
    Mapping(BTreeMap<String, Rc<Node>>),
}

impl Node {
    fn to_value(&self) -> Value {
        match self {
            Node::Scalar(value) => value.clone(),
            Node::Sequence(items) => {
                Value::Array(items.iter().map(|item| item.to_value()).collect())
            }
            Node::Mapping(members) => Value::Object(
                members
                    .iter()
                    .map(|(key, member)| (key.clone(), member.to_value()))
                    .collect::<Map<String, Value>>(),
            ),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Expansion {
    nodes: usize,
    scalar_bytes: usize,
}

impl Sub for Expansion {
    type Output = Expansion;

    fn sub(self, earlier: Expansion) -> Expansion {
        Expansion {
            nodes: self.nodes - earlier.nodes,
            scalar_bytes: self.scalar_bytes - earlier.scalar_bytes,
        }
    }
}

#[derive(Clone)]
struct Anchored {
    node: Rc<Node>,
    expansion: Expansion,
    depth: usize,
}

#[derive(Clone)]
enum Segment {
    Key(String),
    Index(usize),
}

enum Content {
    Sequence(Vec<Rc<Node>>),
    Mapping {
        members: BTreeMap<String, Rc<Node>>,
        key: Option<String>,
    },
}

impl Content {
    fn next_segment(&self) -> Option<Segment> {
        match self {
            Content::Sequence(items) => Some(Segment::Index(items.len())),
            Content::Mapping { key, .. } => key.clone().map(Segment::Key),
        }
    }
}

struct Frame {
    segment: Option<Segment>,
    anchor: usize,
    opened_at: Expansion,
    deepest_child: usize,
    content: Content,
}

#[derive(Default)]
struct Builder {
    frames: Vec<Frame>,
    anchors: BTreeMap<usize, Anchored>,
    expansion: Expansion,
    aliases: usize,
    root: Option<Rc<Node>>,
}

impl Builder {
    fn scalar(
        &mut self,
        text: &str,
        style: ScalarStyle,
        anchor: usize,
        tag: Option<&Tag>,
    ) -> Result<(), CoreError> {
        let expansion = Expansion {
            nodes: 1,
            scalar_bytes: text.len(),
        };
        self.charge(expansion)?;
        let value = resolve(text, style, tag).map_err(|problem| self.fail_next(problem))?;
        let node = Rc::new(Node::Scalar(value));
        self.remember(anchor, &node, expansion, 0);
        self.deliver(node, 0)
    }

    fn open(
        &mut self,
        content: Content,
        anchor: usize,
        tag: Option<&Tag>,
    ) -> Result<(), CoreError> {
        let expected = match content {
            Content::Sequence(_) => SEQUENCE_TAG,
            Content::Mapping { .. } => MAPPING_TAG,
        };
        if tag.is_some_and(|tag| core_suffix(tag) != Some(expected)) {
            return Err(self.fail_next(UNSUPPORTED_TAG));
        }
        self.check_depth(self.frames.len() + 1)?;
        let opened_at = self.expansion;
        self.charge(Expansion {
            nodes: 1,
            scalar_bytes: 0,
        })?;
        self.frames.push(Frame {
            segment: self.next_segment(),
            anchor,
            opened_at,
            deepest_child: 0,
            content,
        });
        Ok(())
    }

    fn close(&mut self) -> Result<(), CoreError> {
        let frame = self
            .frames
            .pop()
            .expect("the parser closes only collections it opened");
        let node = Rc::new(match frame.content {
            Content::Sequence(items) => Node::Sequence(items),
            Content::Mapping { members, key: None } => Node::Mapping(members),
            Content::Mapping { key: Some(_), .. } => {
                unreachable!("the parser emits a value for every mapping key")
            }
        });
        let depth = frame.deepest_child + 1;
        self.remember(frame.anchor, &node, self.expansion - frame.opened_at, depth);
        self.deliver(node, depth)
    }

    fn alias(&mut self, anchor: usize) -> Result<(), CoreError> {
        self.aliases += 1;
        if self.aliases > MAX_ALIASES {
            return Err(self.fail_next(&format!("exceeds {MAX_ALIASES} aliases")));
        }
        let anchored = self
            .anchors
            .get(&anchor)
            .cloned()
            .ok_or_else(|| self.fail_next(UNFINISHED_ANCHOR))?;
        self.check_depth(self.frames.len() + anchored.depth)?;
        self.charge(anchored.expansion)?;
        self.deliver(anchored.node, anchored.depth)
    }

    fn remember(&mut self, anchor: usize, node: &Rc<Node>, expansion: Expansion, depth: usize) {
        if anchor == 0 {
            return;
        }
        let anchored = Anchored {
            node: Rc::clone(node),
            expansion,
            depth,
        };
        self.anchors.insert(anchor, anchored);
    }

    fn charge(&mut self, cost: Expansion) -> Result<(), CoreError> {
        let nodes = self.expansion.nodes + cost.nodes;
        if nodes > MAX_EXPANDED_NODES {
            return Err(self.fail_next(&format!("exceeds {MAX_EXPANDED_NODES} expanded nodes")));
        }
        let scalar_bytes = self.expansion.scalar_bytes + cost.scalar_bytes;
        if scalar_bytes > MAX_EXPANDED_SCALAR_BYTES {
            return Err(self.fail_next(&format!(
                "exceeds {MAX_EXPANDED_SCALAR_BYTES} expanded scalar bytes"
            )));
        }
        self.expansion = Expansion {
            nodes,
            scalar_bytes,
        };
        Ok(())
    }

    fn check_depth(&self, depth: usize) -> Result<(), CoreError> {
        let segments = self.segments_to(self.next_segment());
        with_path(&segments, &Path::Root, &|path| check_depth(depth, path))
    }

    fn deliver(&mut self, node: Rc<Node>, depth: usize) -> Result<(), CoreError> {
        let Some(frame) = self.frames.last_mut() else {
            self.root = Some(node);
            return Ok(());
        };
        match &mut frame.content {
            Content::Sequence(items) => items.push(node),
            Content::Mapping { members, key } => match key.take() {
                Some(key) => {
                    members.insert(key, node);
                }
                None => {
                    let Node::Scalar(Value::String(name)) = node.as_ref() else {
                        return Err(self.fail_next(KEY_NOT_STRING));
                    };
                    if members.contains_key(name) {
                        let segment = Segment::Key(name.clone());
                        return Err(self.fail_at(Some(segment), DUPLICATE_KEY));
                    }
                    *key = Some(name.clone());
                    return Ok(());
                }
            },
        }
        frame.deepest_child = frame.deepest_child.max(depth);
        Ok(())
    }

    fn next_segment(&self) -> Option<Segment> {
        self.frames
            .last()
            .and_then(|frame| frame.content.next_segment())
    }

    fn fail_next(&self, problem: &str) -> CoreError {
        self.fail_at(self.next_segment(), problem)
    }

    fn fail_at(&self, last: Option<Segment>, problem: &str) -> CoreError {
        let segments = self.segments_to(last);
        with_path(&segments, &Path::Root, &|path| invalid_input(path, problem))
    }

    fn segments_to(&self, last: Option<Segment>) -> Vec<Segment> {
        self.frames
            .iter()
            .filter_map(|frame| frame.segment.clone())
            .chain(last)
            .collect()
    }
}

fn with_path<T>(segments: &[Segment], parent: &Path, finish: &dyn Fn(&Path) -> T) -> T {
    match segments.split_first() {
        None => finish(parent),
        Some((Segment::Key(key), rest)) => with_path(rest, &parent.key(key), finish),
        Some((Segment::Index(index), rest)) => with_path(rest, &parent.index(*index), finish),
    }
}

fn core_suffix(tag: &Tag) -> Option<&str> {
    (tag.handle == CORE_SCHEMA_HANDLE).then_some(tag.suffix.as_str())
}

fn resolve(text: &str, style: ScalarStyle, tag: Option<&Tag>) -> Result<Value, &'static str> {
    let Some(tag) = tag else {
        return match style {
            ScalarStyle::Plain => resolve_plain(text),
            _ => Ok(Value::String(text.to_owned())),
        };
    };
    let resolved = match core_suffix(tag) {
        Some("str") => Some(Ok(Value::String(text.to_owned()))),
        Some("null") => NULL_WORDS.contains(&text).then_some(Ok(Value::Null)),
        Some("bool") => parse_bool(text).map(|flag| Ok(Value::Bool(flag))),
        Some("int") => parse_int(text),
        Some("float") => parse_float(text),
        _ => return Err(UNSUPPORTED_TAG),
    };
    resolved.unwrap_or(Err(OUTSIDE_TAG))
}

fn resolve_plain(text: &str) -> Result<Value, &'static str> {
    if NULL_WORDS.contains(&text) {
        return Ok(Value::Null);
    }
    if let Some(flag) = parse_bool(text) {
        return Ok(Value::Bool(flag));
    }
    parse_int(text)
        .or_else(|| parse_float(text))
        .unwrap_or_else(|| Ok(Value::String(text.to_owned())))
}

fn parse_bool(text: &str) -> Option<bool> {
    if TRUE_WORDS.contains(&text) {
        Some(true)
    } else if FALSE_WORDS.contains(&text) {
        Some(false)
    } else {
        None
    }
}

fn parse_int(text: &str) -> Option<Result<Value, &'static str>> {
    if let Some(digits) = text.strip_prefix(OCTAL_PREFIX) {
        return parse_radix(digits, 8);
    }
    if let Some(digits) = text.strip_prefix(HEX_PREFIX) {
        return parse_radix(digits, 16);
    }
    let unsigned = text.strip_prefix(SIGNS).unwrap_or(text);
    if !is_digits(unsigned) {
        return None;
    }
    let number = match text.strip_prefix('-') {
        Some(_) => text.parse::<i64>().ok().map(Value::from),
        None => text.parse::<u64>().ok().map(Value::from),
    };
    Some(number.ok_or(INTEGER_RANGE))
}

fn parse_radix(digits: &str, radix: u32) -> Option<Result<Value, &'static str>> {
    let is_radix_digits = !digits.is_empty() && digits.chars().all(|digit| digit.is_digit(radix));
    is_radix_digits.then(|| {
        u64::from_str_radix(digits, radix)
            .map(Value::from)
            .map_err(|_| INTEGER_RANGE)
    })
}

fn parse_float(text: &str) -> Option<Result<Value, &'static str>> {
    let unsigned = text.strip_prefix(SIGNS).unwrap_or(text);
    if INFINITY_WORDS.contains(&unsigned) || NAN_WORDS.contains(&text) {
        return Some(Err(NOT_FINITE));
    }
    is_core_float(unsigned).then(|| finite(text))
}

fn finite(text: &str) -> Result<Value, &'static str> {
    text.parse::<f64>()
        .ok()
        .filter(|number| number.is_finite())
        .map(Value::from)
        .ok_or(NOT_FINITE)
}

fn is_core_float(unsigned: &str) -> bool {
    let (mantissa, exponent) = match unsigned.split_once(EXPONENT_MARKS) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (unsigned, None),
    };
    let is_mantissa = match mantissa.split_once('.') {
        Some(("", fraction)) => is_digits(fraction),
        Some((whole, fraction)) => is_digits(whole) && (fraction.is_empty() || is_digits(fraction)),
        None => is_digits(mantissa),
    };
    let is_exponent =
        exponent.is_none_or(|exponent| is_digits(exponent.strip_prefix(SIGNS).unwrap_or(exponent)));
    is_mantissa && is_exponent
}

fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}
