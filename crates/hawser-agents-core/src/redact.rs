use std::borrow::Cow;
use std::cmp::Reverse;
use std::fmt;
use std::ops::{Range, RangeInclusive};
use std::sync::{Arc, LazyLock};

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
use crate::secret_forms::{Form, NamedText, SecretForms, derive};

const WORD_BITS: usize = u64::BITS as usize;
const BYTE_VALUES: usize = 1 << u8::BITS;
const PAIR_WORDS: usize = BYTE_VALUES * BYTE_VALUES / WORD_BITS;
const BYTE_WORDS: usize = BYTE_VALUES / WORD_BITS;
const PREFIX_BYTES: usize = size_of::<u64>();
const PREFIX_SLOT_WORDS: usize = (1 << u16::BITS) / WORD_BITS;
const PREFIX_HASH_MULTIPLIER: u64 = 0x9E37_79B9_7F4A_7C15;
const JSON_ESCAPED_BELOW: u8 = 0x20;
const PLACEHOLDER_OPEN: &str = "[REDACTED:";
const PLACEHOLDER_CLOSE: char = ']';
const WILDCARD: &str = "*";
const PAST_THE_END: &str = "-";
const ESCAPE_INTRODUCER: char = '\\';
const SHORT_ESCAPE_LEN: usize = 2;
pub(crate) const UNICODE_ESCAPE_PREFIX: &[u8] = b"\\u";
const UNICODE_ESCAPE_LEN: usize = 6;
const HEX_RADIX: u32 = 16;
const HEX_DIGIT_BITS: u32 = 4;
const BACKSLASH: u8 = b'\\';
const QUOTE: u8 = b'"';
const ANY_NUMBER_OF_BACKSLASHES: usize = usize::MAX;

static CONTROL_ESCAPES_AFTER_BACKSLASH: LazyLock<Vec<String>> = LazyLock::new(|| {
    (0..JSON_ESCAPED_BELOW)
        .map(|control| {
            let escaped = json_string_body(char::from(control).encode_utf8(&mut [0; 4]));
            escaped[ESCAPE_INTRODUCER.len_utf8()..].to_owned()
        })
        .collect()
});

#[derive(Default)]
pub struct Secrets {
    decoded: Matcher,
    in_json: Option<Matcher>,
}

#[derive(Default)]
struct Matcher {
    patterns: Vec<Pattern>,
    first_pairs: Vec<u64>,
    first_bytes: [u64; BYTE_WORDS],
    prefixes: PrefixFilter,
    half_escaped: Option<Box<HalfEscaped>>,
    named_text: Arc<NamedText>,
}

#[derive(Default)]
struct HalfEscaped {
    patterns: Vec<Pattern>,
    skeleton_starts: Vec<u64>,
    first_bytes: [u64; BYTE_WORDS],
    longest_written: usize,
    most_leading_backslashes: usize,
}

enum Writing {
    Whole(usize),
    Unfinished,
    Absent,
}

enum Found<'m> {
    Secret { form: &'m Form, len: usize },
    Unfinished,
    Nothing,
}

#[derive(Default)]
struct PrefixFilter {
    compared_bits: u64,
    slots: Vec<u64>,
}

struct Pattern {
    form: Form,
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

struct Scanned<'m> {
    secrets: Vec<SecretSpan<'m>>,
    consumed: usize,
}

struct SecretSpan<'m> {
    name: &'m str,
    range: Range<usize>,
}

struct ChangedEscape {
    raw: Range<usize>,
    normalized: Range<usize>,
}

impl Secrets {
    pub fn new(named_values: Vec<(String, String)>) -> Secrets {
        let SecretForms {
            named_text,
            decoded,
            in_json,
            half_escaped,
        } = derive(named_values);
        let named_text = Arc::new(named_text);
        let in_json = (!in_json.is_empty())
            .then(|| Matcher::new(Arc::clone(&named_text), in_json, half_escaped));
        Secrets {
            decoded: Matcher::new(named_text, decoded, Vec::new()),
            in_json,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.decoded.patterns.is_empty()
    }

    fn may_be_in_json(&self, json: &str) -> bool {
        self.json_matcher().holds_exact_form(json)
    }

    fn json_matcher(&self) -> &Matcher {
        self.in_json.as_ref().unwrap_or(&self.decoded)
    }
}

pub(crate) fn is_json_escaped(byte: u8) -> bool {
    byte == QUOTE || byte == BACKSLASH || byte < JSON_ESCAPED_BELOW
}

pub(crate) fn json_string_body(text: &str) -> String {
    let quoted = canonical::string(text);
    let quoted = quoted.as_str();
    quoted[1..quoted.len() - 1].to_owned()
}

fn distinct_by_value(named_text: &NamedText, mut forms: Vec<Form>) -> Vec<Form> {
    let NamedText { names, text } = named_text;
    let value = |form: &Form| &text[form.range.clone()];
    let name = |form: &Form| form.name.map(|secret| &names[secret]);
    forms.sort_by(|left, right| {
        value(left)
            .cmp(value(right))
            .then_with(|| name(left).cmp(&name(right)))
    });
    forms.dedup_by(|later, kept| value(later) == value(kept));
    forms
}

fn longest_shorter_prefix(
    patterns: &[Pattern],
    is_prefix_of_the_next: impl Fn(&Pattern) -> bool,
) -> Option<usize> {
    let mut shorter = patterns.len().checked_sub(1);
    while let Some(index) = shorter {
        let earlier = &patterns[index];
        if is_prefix_of_the_next(earlier) {
            break;
        }
        shorter = earlier.longest_shorter_prefix;
    }
    shorter
}

impl Matcher {
    fn new(named_text: Arc<NamedText>, forms: Vec<Form>, half_escaped: Vec<Form>) -> Matcher {
        if forms.is_empty() {
            return Matcher::default();
        }
        let forms = distinct_by_value(&named_text, forms);
        let value = |form: &Form| &named_text.text[form.range.clone()];
        let prefixes = PrefixFilter::of(forms.iter().map(value));
        let mut matcher = Matcher {
            patterns: Vec::with_capacity(forms.len()),
            first_pairs: vec![0; PAIR_WORDS],
            first_bytes: [0; BYTE_WORDS],
            prefixes,
            half_escaped: None,
            named_text,
        };
        for form in forms {
            matcher.add(form);
        }
        if !half_escaped.is_empty() {
            matcher.add_half_escaped(half_escaped);
        }
        matcher
    }

    fn add_half_escaped(&mut self, forms: Vec<Form>) {
        let values = &self.named_text.text;
        let value = |form: &Form| &values[form.range.clone()];
        let mut forms = distinct_by_value(&self.named_text, forms);
        forms.sort_by(|left, right| skeleton(value(left)).cmp(skeleton(value(right))));
        let mut half_escaped = HalfEscaped::default();
        for form in forms {
            for first in first_bytes_written(value(&form)) {
                for second in second_bytes_written(value(&form)) {
                    set_bit(&mut self.first_pairs, pair_index(first, second));
                }
            }
            half_escaped.add(values, form);
        }
        self.half_escaped = Some(Box::new(half_escaped));
    }

    fn value(&self, pattern: &Pattern) -> &[u8] {
        &self.named_text.text[pattern.form.range.clone()]
    }

    fn name(&self, form: &Form) -> &str {
        form.name
            .map_or("", |secret| &self.named_text.names[secret])
    }

    fn add(&mut self, form: Form) {
        let bytes = &self.named_text.text[form.range.clone()];
        let shorter = longest_shorter_prefix(&self.patterns, |earlier| {
            bytes.starts_with(self.value(earlier))
        });
        let first = bytes[0];
        set_bit(&mut self.first_bytes, usize::from(first));
        match bytes.get(1) {
            Some(&second) => set_bit(&mut self.first_pairs, pair_index(first, second)),
            None => (0..=u8::MAX)
                .for_each(|second| set_bit(&mut self.first_pairs, pair_index(first, second))),
        }
        self.patterns.push(Pattern {
            form,
            longest_shorter_prefix: shorter,
        });
    }

    fn rewrite<'t>(&self, text: &'t str, tail: Tail) -> Rewritten<'t> {
        let Scanned { secrets, consumed } = self.scan(text, tail);
        Rewritten {
            text: with_placeholders(&text[..consumed], &secrets),
            consumed,
        }
    }

    fn scan(&self, text: &str, tail: Tail) -> Scanned<'_> {
        let mut secrets = Vec::new();
        let mut consumed = text.len();
        if self.patterns.is_empty() {
            return Scanned { secrets, consumed };
        }
        let bytes = text.as_bytes();
        let mut exact = self.next_candidate(bytes, 0);
        let mut half_escaped = self.next_half_escaped_start(bytes, 0);
        while let Some(start) = [exact, half_escaped].into_iter().flatten().min() {
            let rest = &bytes[start..];
            let mut found = Found::Nothing;
            if exact == Some(start) {
                found = self.exact_form(rest, tail);
            }
            if half_escaped == Some(start) {
                found = self.or_longer_half_escaped(found, rest, tail);
            }
            let from = match found {
                Found::Secret { form, len } => {
                    let end = start + len;
                    secrets.push(SecretSpan {
                        name: self.name(form),
                        range: start..end,
                    });
                    end
                }
                Found::Unfinished => {
                    consumed = start;
                    break;
                }
                Found::Nothing => start + 1,
            };
            if exact.is_some_and(|candidate| candidate < from) {
                exact = self.next_candidate(bytes, from);
            }
            if half_escaped.is_some_and(|candidate| candidate < from) {
                half_escaped = self.next_half_escaped_start(bytes, from);
            }
        }
        Scanned { secrets, consumed }
    }

    fn holds_exact_form(&self, text: &str) -> bool {
        if self.patterns.is_empty() {
            return false;
        }
        let bytes = text.as_bytes();
        let mut from = 0;
        while let Some(start) = self.next_candidate(bytes, from) {
            let found = self.exact_form(&bytes[start..], Tail::Complete);
            if matches!(found, Found::Secret { .. }) {
                return true;
            }
            from = start + 1;
        }
        false
    }

    fn next_candidate(&self, bytes: &[u8], from: usize) -> Option<usize> {
        let unscanned = &bytes[from..];
        let pair_start = unscanned.windows(2).enumerate().position(|(offset, pair)| {
            bit(&self.first_pairs, pair_index(pair[0], pair[1]))
                && self.prefixes.may_start_pattern(&unscanned[offset..])
        });
        if let Some(offset) = pair_start {
            return Some(from + offset);
        }
        let last = bytes.len().checked_sub(1).filter(|&last| last >= from)?;
        bit(&self.first_bytes, usize::from(bytes[last])).then_some(last)
    }

    fn next_half_escaped_start(&self, bytes: &[u8], from: usize) -> Option<usize> {
        let half_escaped = self.half_escaped.as_deref()?;
        (from..bytes.len()).find(|&at| {
            let first = bytes[at];
            bit(&half_escaped.first_bytes, usize::from(first))
                && bytes
                    .get(at + 1)
                    .is_none_or(|&second| bit(&self.first_pairs, pair_index(first, second)))
        })
    }

    fn exact_form(&self, rest: &[u8], tail: Tail) -> Found<'_> {
        let after = self
            .patterns
            .partition_point(|pattern| self.value(pattern) <= rest);
        if tail == Tail::Open && self.may_grow_into_pattern(after, rest) {
            return Found::Unfinished;
        }
        match self.longest_prefix(after, rest) {
            Some(pattern) => Found::Secret {
                form: &pattern.form,
                len: pattern.form.range.len(),
            },
            None => Found::Nothing,
        }
    }

    fn or_longer_half_escaped<'m>(
        &'m self,
        exact: Found<'m>,
        rest: &[u8],
        tail: Tail,
    ) -> Found<'m> {
        let Some(half_escaped) = self.half_escaped.as_deref() else {
            return exact;
        };
        if matches!(exact, Found::Unfinished) {
            return exact;
        }
        let values = &self.named_text.text;
        match half_escaped.longest_writing(values, rest, tail) {
            longer @ Found::Secret { len, .. } if exact.len() < len => longer,
            Found::Unfinished => Found::Unfinished,
            Found::Secret { .. } | Found::Nothing => exact,
        }
    }

    fn may_grow_into_pattern(&self, after: usize, rest: &[u8]) -> bool {
        self.patterns
            .get(after)
            .is_some_and(|longer| self.value(longer).starts_with(rest))
    }

    fn longest_prefix(&self, after: usize, rest: &[u8]) -> Option<&Pattern> {
        let mut candidate = after.checked_sub(1);
        while let Some(index) = candidate {
            let pattern = &self.patterns[index];
            if rest.starts_with(self.value(pattern)) {
                return Some(pattern);
            }
            candidate = pattern.longest_shorter_prefix;
        }
        None
    }
}

impl Found<'_> {
    fn len(&self) -> usize {
        match self {
            Found::Secret { len, .. } => *len,
            Found::Unfinished | Found::Nothing => 0,
        }
    }
}

impl HalfEscaped {
    fn add(&mut self, values: &[u8], form: Form) {
        let value = &values[form.range.clone()];
        let shorter = longest_shorter_prefix(&self.patterns, |earlier| {
            starts_with(
                skeleton(value),
                skeleton(&values[earlier.form.range.clone()]),
            )
        });
        for first in first_bytes_written(value) {
            set_bit(&mut self.first_bytes, usize::from(first));
        }
        self.longest_written = self.longest_written.max(longest_written(value));
        self.most_leading_backslashes = self
            .most_leading_backslashes
            .max(most_leading_backslashes_written(value));
        self.skeleton_starts.push(skeleton_start(value));
        self.patterns.push(Pattern {
            form,
            longest_shorter_prefix: shorter,
        });
    }

    fn longest_writing(&self, values: &[u8], rest: &[u8], tail: Tail) -> Found<'_> {
        let most_leading = self.most_leading_backslashes;
        if rest.len() > most_leading && leading_backslashes(&rest[..=most_leading]) > most_leading {
            return Found::Nothing;
        }
        let reach = rest.len().min(self.longest_written);
        let within_reach = &rest[..reach];
        let text_ends_within_reach = reach == rest.len();
        let value = |pattern: &Pattern| &values[pattern.form.range.clone()];
        let start = skeleton_start(within_reach);
        let before_alike = self.skeleton_starts.partition_point(|&other| other < start);
        let after_alike = self
            .skeleton_starts
            .partition_point(|&other| other <= start);
        let after = before_alike
            + self.patterns[before_alike..after_alike]
                .partition_point(|pattern| skeleton(value(pattern)).le(skeleton(within_reach)));
        let may_grow_into_a_writing = tail == Tail::Open
            && text_ends_within_reach
            && self.patterns[after..]
                .iter()
                .take_while(|longer| starts_with(skeleton(value(longer)), skeleton(within_reach)))
                .any(|longer| {
                    matches!(
                        half_escaped_writing(value(longer), rest, tail),
                        Writing::Unfinished
                    )
                });
        if may_grow_into_a_writing {
            return Found::Unfinished;
        }
        let mut longest = Found::Nothing;
        let mut candidate = after.checked_sub(1);
        while let Some(index) = candidate {
            let pattern = &self.patterns[index];
            match half_escaped_writing(value(pattern), rest, tail) {
                Writing::Whole(len) if longest.len() < len => {
                    longest = Found::Secret {
                        form: &pattern.form,
                        len,
                    };
                }
                Writing::Unfinished => return Found::Unfinished,
                Writing::Whole(_) | Writing::Absent => {}
            }
            candidate = pattern.longest_shorter_prefix;
        }
        longest
    }
}

fn skeleton(bytes: &[u8]) -> impl Iterator<Item = u8> {
    bytes
        .iter()
        .filter(|&&byte| byte != BACKSLASH)
        .flat_map(|byte| {
            if *byte < JSON_ESCAPED_BELOW {
                CONTROL_ESCAPES_AFTER_BACKSLASH[usize::from(*byte)].as_bytes()
            } else {
                std::slice::from_ref(byte)
            }
        })
        .copied()
}

fn skeleton_start(bytes: &[u8]) -> u64 {
    let mut start = [0; size_of::<u64>()];
    for (slot, byte) in start.iter_mut().zip(skeleton(bytes)) {
        *slot = byte;
    }
    u64::from_be_bytes(start)
}

fn starts_with(mut text: impl Iterator<Item = u8>, mut prefix: impl Iterator<Item = u8>) -> bool {
    prefix.all(|byte| text.next() == Some(byte))
}

fn longest_written(value: &[u8]) -> usize {
    let written = |&byte: &u8| match CONTROL_ESCAPES_AFTER_BACKSLASH.get(usize::from(byte)) {
        Some(escape) => ESCAPE_INTRODUCER.len_utf8() + escape.len(),
        None if is_json_escaped(byte) => SHORT_ESCAPE_LEN,
        None => 1,
    };
    value.iter().map(written).sum()
}

fn most_leading_backslashes_written(value: &[u8]) -> usize {
    let leading = leading_backslashes(value);
    if leading == value.len() {
        ANY_NUMBER_OF_BACKSLASHES
    } else {
        2 * leading + 1
    }
}

fn first_bytes_written(value: &[u8]) -> impl Iterator<Item = u8> {
    let first = value[0];
    let escaped = is_json_escaped(first).then_some(BACKSLASH);
    [Some(first), escaped].into_iter().flatten()
}

fn second_bytes_written(value: &[u8]) -> Vec<u8> {
    let first = value[0];
    let Some(&second) = value.get(1) else {
        return (0..=u8::MAX).collect();
    };
    let escape_letter = CONTROL_ESCAPES_AFTER_BACKSLASH
        .get(usize::from(first))
        .map(|escape| escape.as_bytes()[0]);
    [Some(BACKSLASH), Some(first), Some(second), escape_letter]
        .into_iter()
        .flatten()
        .collect()
}

fn half_escaped_writing(value: &[u8], text: &[u8], tail: Tail) -> Writing {
    let mut value_at = 0;
    let mut text_at = 0;
    loop {
        let in_value = leading_backslashes(&value[value_at..]);
        let all_escaped = 2 * in_value;
        let unread = &text[text_at..];
        let one_past_every_writing = unread.len().min(all_escaped + 2);
        let in_text = leading_backslashes(&unread[..one_past_every_writing]);
        let after_run = &unread[in_text..];
        let Some(&character) = value.get(value_at + in_value) else {
            let may_take_more = after_run.is_empty() && tail == Tail::Open;
            if may_take_more && in_text < all_escaped {
                return Writing::Unfinished;
            }
            if in_text < in_value {
                return Writing::Absent;
            }
            return Writing::Whole(text_at + in_text.min(all_escaped));
        };
        match written_character(character, in_value..=all_escaped, in_text, after_run, tail) {
            Ok(len) => {
                value_at += in_value + 1;
                text_at += in_text + len;
            }
            Err(stopped) => return stopped,
        }
    }
}

fn leading_backslashes(bytes: &[u8]) -> usize {
    bytes.iter().take_while(|&&byte| byte == BACKSLASH).count()
}

fn written_character(
    character: u8,
    backslashes_written: RangeInclusive<usize>,
    in_text: usize,
    after_run: &[u8],
    tail: Tail,
) -> Result<usize, Writing> {
    let (fewest, most) = backslashes_written.into_inner();
    let is_control = character < JSON_ESCAPED_BELOW;
    let Some(&written) = after_run.first() else {
        let most_with_its_escape = most + usize::from(character == QUOTE || is_control);
        let may_still_match = tail == Tail::Open && in_text <= most_with_its_escape;
        return Err(if may_still_match {
            Writing::Unfinished
        } else {
            Writing::Absent
        });
    };
    let before_plain = fewest..=most + usize::from(character == QUOTE);
    if written == character && before_plain.contains(&in_text) {
        return Ok(1);
    }
    let before_escaped = fewest + 1..=most + 1;
    if !is_control || !before_escaped.contains(&in_text) {
        return Err(Writing::Absent);
    }
    let escape = CONTROL_ESCAPES_AFTER_BACKSLASH[usize::from(character)].as_bytes();
    if after_run.starts_with(escape) {
        return Ok(escape.len());
    }
    Err(if tail == Tail::Open && escape.starts_with(after_run) {
        Writing::Unfinished
    } else {
        Writing::Absent
    })
}

impl PrefixFilter {
    fn of<'p>(patterns: impl Iterator<Item = &'p [u8]> + Clone) -> PrefixFilter {
        let compared_bytes = patterns
            .clone()
            .map(<[u8]>::len)
            .fold(PREFIX_BYTES, usize::min);
        let mut compared = [0; PREFIX_BYTES];
        compared[..compared_bytes].fill(u8::MAX);
        let mut filter = PrefixFilter {
            compared_bits: u64::from_le_bytes(compared),
            slots: vec![0; PREFIX_SLOT_WORDS],
        };
        for pattern in patterns {
            let mut prefix = [0; PREFIX_BYTES];
            prefix[..compared_bytes].copy_from_slice(&pattern[..compared_bytes]);
            let slot = filter.slot(prefix);
            set_bit(&mut filter.slots, slot);
        }
        filter
    }

    fn may_start_pattern(&self, rest: &[u8]) -> bool {
        rest.first_chunk()
            .is_none_or(|&prefix| bit(&self.slots, self.slot(prefix)))
    }

    fn slot(&self, prefix: [u8; PREFIX_BYTES]) -> usize {
        let compared = u64::from_le_bytes(prefix) & self.compared_bits;
        let [.., low, high] = compared.wrapping_mul(PREFIX_HASH_MULTIPLIER).to_le_bytes();
        usize::from(u16::from_le_bytes([low, high]))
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

fn with_placeholders<'t>(text: &'t str, secrets: &[SecretSpan]) -> Cow<'t, str> {
    if secrets.is_empty() {
        return Cow::Borrowed(text);
    }
    let mut output = String::new();
    let mut copied = 0;
    for secret in secrets {
        output.push_str(&text[copied..secret.range.start]);
        output.push_str(PLACEHOLDER_OPEN);
        output.push_str(secret.name);
        output.push(PLACEHOLDER_CLOSE);
        copied = secret.range.end;
    }
    output.push_str(&text[copied..]);
    Cow::Owned(output)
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

#[derive(Default)]
pub struct JsonStreamRedactor {
    unfinished_escape: String,
    pending: String,
}

impl JsonStreamRedactor {
    pub fn push(&mut self, secrets: &Secrets, json_text: &str) -> String {
        let raw = if self.unfinished_escape.is_empty() {
            Cow::Borrowed(json_text)
        } else {
            self.unfinished_escape.push_str(json_text);
            Cow::Owned(std::mem::take(&mut self.unfinished_escape))
        };
        let unfinished_from = normalize_escapes(&raw, &mut self.pending, |_| {});
        self.unfinished_escape.push_str(&raw[unfinished_from..]);
        let rewritten = secrets.json_matcher().rewrite(&self.pending, Tail::Open);
        let consumed = rewritten.consumed;
        let output = rewritten.text.into_owned();
        self.pending.drain(..consumed);
        output
    }

    pub fn finish(self, secrets: &Secrets) -> String {
        let normalized = self.pending + &self.unfinished_escape;
        let rewritten = secrets.json_matcher().rewrite(&normalized, Tail::Complete);
        rewritten.text.into_owned()
    }
}

enum Escape {
    Decoded { character: char, len: usize },
    Invalid,
    Unfinished,
}

pub(crate) fn escapes_normalized(raw: &str) -> String {
    normalized_whole(raw, |_| {})
}

fn normalized_whole(raw: &str, on_changed: impl FnMut(ChangedEscape)) -> String {
    let mut normalized = String::with_capacity(raw.len());
    let unfinished_from = normalize_escapes(raw, &mut normalized, on_changed);
    normalized.push_str(&raw[unfinished_from..]);
    normalized
}

fn normalize_escapes(
    raw: &str,
    normalized: &mut String,
    mut on_changed: impl FnMut(ChangedEscape),
) -> usize {
    let mut copied = 0;
    while let Some(offset) = raw[copied..].find(ESCAPE_INTRODUCER) {
        let escape_start = copied + offset;
        normalized.push_str(&raw[copied..escape_start]);
        copied = escape_start
            + match read_escape(&raw.as_bytes()[escape_start..]) {
                Escape::Decoded { character, len } => {
                    let written = json_string_body(character.encode_utf8(&mut [0; 4]));
                    let raw_range = escape_start..escape_start + len;
                    let normalized_start = normalized.len();
                    normalized.push_str(&written);
                    if raw[raw_range.clone()] != written {
                        on_changed(ChangedEscape {
                            raw: raw_range,
                            normalized: normalized_start..normalized.len(),
                        });
                    }
                    len
                }
                Escape::Invalid => {
                    normalized.push(ESCAPE_INTRODUCER);
                    ESCAPE_INTRODUCER.len_utf8()
                }
                Escape::Unfinished => return escape_start,
            };
    }
    normalized.push_str(&raw[copied..]);
    raw.len()
}

fn read_escape(escape: &[u8]) -> Escape {
    let Some(&kind) = escape.get(ESCAPE_INTRODUCER.len_utf8()) else {
        return Escape::Unfinished;
    };
    let character = match kind {
        b'"' => '"',
        b'\\' => '\\',
        b'/' => '/',
        b'b' => '\u{8}',
        b'f' => '\u{c}',
        b'n' => '\n',
        b'r' => '\r',
        b't' => '\t',
        b'u' => return read_unicode_escape(escape),
        _ => return Escape::Invalid,
    };
    Escape::Decoded {
        character,
        len: SHORT_ESCAPE_LEN,
    }
}

fn read_unicode_escape(escape: &[u8]) -> Escape {
    let first = match read_utf16_unit(escape) {
        Ok(unit) => unit,
        Err(stopped) => return stopped,
    };
    if let Some(Ok(character)) = char::decode_utf16([first]).next() {
        return Escape::Decoded {
            character,
            len: UNICODE_ESCAPE_LEN,
        };
    }
    let second = match read_utf16_unit(&escape[UNICODE_ESCAPE_LEN..]) {
        Ok(unit) => unit,
        Err(stopped) => return stopped,
    };
    match char::decode_utf16([first, second]).next() {
        Some(Ok(character)) => Escape::Decoded {
            character,
            len: 2 * UNICODE_ESCAPE_LEN,
        },
        _ => Escape::Invalid,
    }
}

fn read_utf16_unit(escape: &[u8]) -> Result<u16, Escape> {
    let shown = &escape[..escape.len().min(UNICODE_ESCAPE_LEN)];
    let (prefix, digits) = shown.split_at(shown.len().min(UNICODE_ESCAPE_PREFIX.len()));
    if !UNICODE_ESCAPE_PREFIX.starts_with(prefix) {
        return Err(Escape::Invalid);
    }
    let unit = digits
        .iter()
        .try_fold(0, |unit: u16, &digit| {
            let value = char::from(digit).to_digit(HEX_RADIX)?;
            Some(unit << HEX_DIGIT_BITS | u16::try_from(value).ok()?)
        })
        .ok_or(Escape::Invalid)?;
    if shown.len() < UNICODE_ESCAPE_LEN {
        return Err(Escape::Unfinished);
    }
    Ok(unit)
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
                arguments: redact_arguments(secrets, arguments),
            },
            Piece::Opaque { provider, value } => Piece::Opaque {
                provider,
                value: redact_json(secrets, value),
            },
        })
        .collect()
}

fn redact_arguments(secrets: &Secrets, arguments: Canonical) -> Canonical {
    let Some(unparsed) = json_string(&arguments) else {
        return redact_json(secrets, arguments);
    };
    match redact_unparsed(secrets, &unparsed) {
        Some(redacted) => canonical::string(&redacted),
        None => arguments,
    }
}

fn json_string(json: &Canonical) -> Option<String> {
    let is_string = json.as_str().starts_with(char::from(QUOTE));
    is_string.then(|| serde_json::from_str(json.as_str()).expect("a canonical JSON string parses"))
}

fn redact_unparsed(secrets: &Secrets, text: &str) -> Option<String> {
    let mut changed = Vec::new();
    let normalized = normalized_whole(text, |escape| changed.push(escape));
    let in_normalized = secrets.json_matcher().scan(&normalized, Tail::Complete);
    let mut found = secrets.decoded.scan(text, Tail::Complete).secrets;
    found.extend(in_normalized.secrets.into_iter().map(|secret| SecretSpan {
        range: raw_range(&secret.range, &changed),
        ..secret
    }));
    match with_placeholders(text, &overlapping_merged(found)) {
        Cow::Owned(redacted) => Some(redacted),
        Cow::Borrowed(_) => None,
    }
}

fn raw_range(normalized: &Range<usize>, changed: &[ChangedEscape]) -> Range<usize> {
    let start = raw_escape_around(normalized.start, changed).start;
    let end = raw_escape_around(normalized.end, changed).end;
    start..end
}

fn raw_escape_around(offset: usize, changed: &[ChangedEscape]) -> Range<usize> {
    let ended = changed.partition_point(|escape| escape.normalized.end <= offset);
    if let Some(escape) = changed.get(ended)
        && escape.normalized.start < offset
    {
        return escape.raw.clone();
    }
    let raw_offset = match ended.checked_sub(1).map(|last| &changed[last]) {
        Some(last) => last.raw.end + (offset - last.normalized.end),
        None => offset,
    };
    raw_offset..raw_offset
}

fn overlapping_merged(mut secrets: Vec<SecretSpan>) -> Vec<SecretSpan> {
    secrets.sort_by_key(|secret| (secret.range.start, Reverse(secret.range.end)));
    let mut merged: Vec<SecretSpan> = Vec::with_capacity(secrets.len());
    for secret in secrets {
        match merged.last_mut() {
            Some(before) if secret.range.start < before.range.end => {
                before.range.end = before.range.end.max(secret.range.end);
                if before.name.is_empty() {
                    before.name = secret.name;
                }
            }
            _ => merged.push(secret),
        }
    }
    merged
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
    deepest_first.sort_by_key(|pointer| Reverse(pointer.0.len()));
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
        | Input::ChildCreated(_)
        | Input::ToolInterrupted(_)) => Ok(unredacted),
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
