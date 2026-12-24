pub mod anthropic;
pub mod gemini;
pub mod neutral;
pub mod openai;
pub mod openai_responses;
pub mod stream;

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use serde_json::Value;

use crate::canonical::{self, Canonical};
use crate::history::{Message, Piece};
use crate::protocol::{ToolOutcome, ToolSpec};
use crate::runtime::{Api, ChainEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provider {
    OpenAi,
    Anthropic,
    Gemini,
    Local,
}

impl Provider {
    pub const ALL: [Provider; 4] = [
        Provider::OpenAi,
        Provider::Anthropic,
        Provider::Gemini,
        Provider::Local,
    ];
    pub const RULE: &str = "must be openai, anthropic, gemini or local";

    pub fn requires_v1(self) -> bool {
        matches!(self, Provider::Gemini | Provider::Local)
    }

    pub fn wire_name(self) -> &'static str {
        match self {
            Provider::OpenAi => "openai",
            Provider::Anthropic => "anthropic",
            Provider::Gemini => "gemini",
            Provider::Local => "local",
        }
    }

    pub fn from_wire_name(name: &str) -> Option<Provider> {
        Provider::ALL
            .into_iter()
            .find(|provider| provider.wire_name() == name)
    }
}

pub fn path(entry: &ChainEntry, stream: bool) -> String {
    match (entry.provider, entry.api) {
        (Provider::OpenAi, Api::Responses) => openai_responses::PATH.to_owned(),
        (Provider::OpenAi | Provider::Local, _) => openai::PATH.to_owned(),
        (Provider::Anthropic, _) => anthropic::PATH.to_owned(),
        (Provider::Gemini, _) => gemini::path(&entry.model, stream),
    }
}

pub fn headers(entry: &ChainEntry) -> &'static [(&'static str, &'static str)] {
    match (entry.provider, entry.api) {
        (Provider::OpenAi | Provider::Local | Provider::Gemini, _) => JSON_HEADERS,
        (Provider::Anthropic, _) => anthropic::HEADERS,
    }
}

pub fn encode(view: &RequestView) -> Canonical {
    match (view.entry.provider, view.entry.api) {
        (Provider::OpenAi, Api::Responses) => openai_responses::encode(view),
        (Provider::OpenAi, _) => openai::encode(view),
        (Provider::Local, _) => openai::encode_local(view),
        (Provider::Anthropic, _) => anthropic::encode(view),
        (Provider::Gemini, _) => gemini::encode(view),
    }
}

pub fn decode(
    entry: &ChainEntry,
    status: u16,
    headers: &BTreeMap<String, String>,
    body: &str,
    now_ms: u64,
) -> Decoded {
    match (entry.provider, entry.api) {
        (Provider::OpenAi, Api::Responses) => {
            openai_responses::decode(&entry.model, status, headers, body, now_ms)
        }
        (Provider::OpenAi | Provider::Local, _) => openai::decode(status, headers, body, now_ms),
        (Provider::Anthropic, _) => anthropic::decode(status, headers, body, now_ms),
        (Provider::Gemini, _) => gemini::decode(status, headers, body, now_ms),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decoded {
    Reply(Reply),
    Failure {
        failure: Failure,
        text: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub parts: Vec<Piece>,
    pub stop: Stop,
    pub usage: Option<Usage>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub class: Class,
    pub status: Option<u16>,
    pub code: Option<String>,
    pub retry_after_ms: Option<u64>,
    pub usage: Option<Usage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub estimated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    RateLimited,
    Overloaded,
    ServerError,
    Timeout,
    Conflict,
    Connection,
    ContextOverflow,
    Rejected,
    InvalidResponse,
    Refused,
}

impl Class {
    pub fn wire_name(self) -> &'static str {
        match self {
            Class::RateLimited => "rate_limited",
            Class::Overloaded => "overloaded",
            Class::ServerError => "server_error",
            Class::Timeout => "timeout",
            Class::Conflict => "conflict",
            Class::Connection => "connection",
            Class::ContextOverflow => "context_overflow",
            Class::Rejected => "rejected",
            Class::InvalidResponse => "invalid_response",
            Class::Refused => "refused",
        }
    }

    pub fn from_wire_name(name: &str) -> Option<Class> {
        Class::ALL
            .into_iter()
            .find(|class| class.wire_name() == name)
    }

    const ALL: [Class; 10] = [
        Class::RateLimited,
        Class::Overloaded,
        Class::ServerError,
        Class::Timeout,
        Class::Conflict,
        Class::Connection,
        Class::ContextOverflow,
        Class::Rejected,
        Class::InvalidResponse,
        Class::Refused,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    End,
    Truncated,
}

impl Stop {
    pub fn wire_name(self) -> &'static str {
        match self {
            Stop::End => "end",
            Stop::Truncated => "truncated",
        }
    }

    pub fn from_wire_name(name: &str) -> Option<Stop> {
        [Stop::End, Stop::Truncated]
            .into_iter()
            .find(|stop| stop.wire_name() == name)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RequestView<'a> {
    pub entry: &'a ChainEntry,
    pub instructions: &'a str,
    pub tools: &'a [&'a ToolSpec],
    pub messages: &'a [Message],
    pub stream: bool,
}

pub fn classify_status(status: u16, headers: &BTreeMap<String, String>) -> Class {
    let class = match status {
        STATUS_TOO_MANY_REQUESTS => Class::RateLimited,
        503 | 529 => Class::Overloaded,
        408 => Class::Timeout,
        409 => Class::Conflict,
        500.. => Class::ServerError,
        _ => Class::Rejected,
    };
    match headers.get(SHOULD_RETRY_HEADER).map(String::as_str) {
        Some("false") => Class::Rejected,
        _ => class,
    }
}

pub fn retry_after_ms(headers: &BTreeMap<String, String>, now_ms: u64) -> Option<u64> {
    let header = |name: &str| headers.get(name).map(String::as_str);
    header(RETRY_AFTER_MS_HEADER)
        .and_then(floored_decimal)
        .or_else(|| {
            let retry_after = header(RETRY_AFTER_HEADER)?;
            match digits(retry_after) {
                Some(seconds) => Some(seconds.saturating_mul(MS_PER_SECOND)),
                None => http_date_delay_ms(retry_after, now_ms),
            }
        })
}

pub fn sanitize_code(code: &str) -> Option<String> {
    let printable_ascii = code
        .bytes()
        .all(|byte| byte.is_ascii_graphic() || byte == b' ');
    let fits = (1..=MAX_CODE_CHARS).contains(&code.len());
    (printable_ascii && fits).then(|| code.to_owned())
}

pub fn sanitize_text(text: &str) -> Option<String> {
    let mut mapped = text
        .chars()
        .map(printable_ascii)
        .skip_while(|&printable| printable == ' ');
    let mut sanitized: String = mapped.by_ref().take(MAX_FAILURE_TEXT_BYTES).collect();
    if mapped.next().is_some() {
        sanitized.truncate(MAX_FAILURE_TEXT_BYTES - TRUNCATION_MARK.len());
        sanitized.push_str(TRUNCATION_MARK);
        return Some(sanitized);
    }
    let kept = sanitized.trim_end_matches(' ');
    (!kept.is_empty()).then(|| kept.to_owned())
}

fn printable_ascii(character: char) -> char {
    match character {
        ' '..='~' => character,
        '\t' | '\n' | '\r' => ' ',
        _ => UNPRINTABLE_MARK,
    }
}

pub fn tool_content(outcome: &ToolOutcome) -> String {
    match outcome {
        ToolOutcome::Output(output) => text_of(output),
        ToolOutcome::Error { message } => {
            canonical::object(&[("error", canonical::string(message).as_str())]).into()
        }
    }
}

fn present<'a>(value: &'a Value, field: &str) -> Option<&'a Value> {
    value.get(field).filter(|member| !member.is_null())
}

pub(crate) fn text_of(value: &Canonical) -> String {
    if value.as_str().starts_with('"') {
        return serde_json::from_str(value.as_str()).expect("a canonical JSON string parses");
    }
    value.as_str().to_owned()
}

pub(crate) fn failure(
    class: Class,
    status: u16,
    code: Option<String>,
    text: Option<String>,
    usage: Option<Usage>,
) -> Decoded {
    Decoded::Failure {
        failure: Failure {
            class,
            status: Some(status),
            code,
            retry_after_ms: None,
            usage,
        },
        text,
    }
}

pub(crate) fn invalid_response(status: u16) -> Decoded {
    failure(Class::InvalidResponse, status, None, None, None)
}

pub(crate) fn is_tool(message: &Message) -> bool {
    matches!(message, Message::Tool { .. })
}

pub(crate) const SUCCESS_STATUSES: RangeInclusive<u16> = 200..=299;
pub(crate) const STATUS_BAD_REQUEST: u16 = 400;
pub(crate) const STATUS_TOO_MANY_REQUESTS: u16 = 429;
const JSON_HEADERS: &[(&str, &str)] = &[("content-type", "application/json")];
const SHOULD_RETRY_HEADER: &str = "x-should-retry";
const RETRY_AFTER_MS_HEADER: &str = "retry-after-ms";
const RETRY_AFTER_HEADER: &str = "retry-after";
const MAX_CODE_CHARS: usize = 64;
pub const MAX_FAILURE_TEXT_BYTES: usize = 512;
const TRUNCATION_MARK: &str = "...";
const UNPRINTABLE_MARK: char = '?';
const MS_PER_SECOND: u64 = 1_000;
const SECONDS_PER_DAY: i64 = 86_400;
const SECONDS_PER_HOUR: i64 = 3_600;
const SECONDS_PER_MINUTE: i64 = 60;
const LEAP_SECOND: i64 = 60;
const DAY_NAMES: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const MONTH_NAMES: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

fn floored_decimal(text: &str) -> Option<u64> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, "0"));
    digits(fraction)?;
    digits(whole)
}

fn digits(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some(text.bytes().fold(0, |value: u64, byte| {
        value
            .saturating_mul(10)
            .saturating_add(u64::from(byte - b'0'))
    }))
}

fn http_date_delay_ms(text: &str, now_ms: u64) -> Option<u64> {
    let at_ms = i128::from(imf_fixdate_epoch_seconds(text)?) * i128::from(MS_PER_SECOND);
    let delay_ms = (at_ms - i128::from(now_ms)).max(0);
    Some(u64::try_from(delay_ms).expect("a four-digit-year date fits u64 milliseconds"))
}

fn imf_fixdate_epoch_seconds(text: &str) -> Option<i64> {
    let (day_name, rest) = text.split_once(", ")?;
    let [day, month, year, time, "GMT"] = rest.split(' ').collect::<Vec<_>>()[..] else {
        return None;
    };
    let [hour, minute, second] = time.split(':').collect::<Vec<_>>()[..] else {
        return None;
    };
    if !DAY_NAMES.contains(&day_name) {
        return None;
    }
    let (_, month) = MONTH_NAMES
        .iter()
        .zip(1..)
        .find(|(name, _)| **name == month)?;
    let day = fixed_digits(day, 2).filter(|day| (1..=31).contains(day))?;
    let year = fixed_digits(year, 4)?;
    let hour = fixed_digits(hour, 2).filter(|hour| *hour < 24)?;
    let minute = fixed_digits(minute, 2).filter(|minute| *minute < 60)?;
    let second = fixed_digits(second, 2).filter(|second| *second <= LEAP_SECOND)?;
    Some(
        days_from_civil(year, month, day) * SECONDS_PER_DAY
            + hour * SECONDS_PER_HOUR
            + minute * SECONDS_PER_MINUTE
            + second,
    )
}

fn fixed_digits(text: &str, width: usize) -> Option<i64> {
    let value = digits(text).filter(|_| text.len() == width)?;
    i64::try_from(value).ok()
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let month_from_march = (month + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}
