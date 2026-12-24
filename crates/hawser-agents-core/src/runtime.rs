use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::codec::Provider;
use crate::codec::openai::REASONING_EFFORT_NONE;
use crate::protocol::{CoreError, Fields, Path, invalid_input};

pub const PAYLOAD_DEPTH_MAX: usize = 64;

const DEFAULT_BUDGETS: Budgets = Budgets {
    model_calls: 50,
    steps: 25,
    tool_calls_per_tool: 20,
    tokens: None,
};
const DEFAULT_RETRY: Retry = Retry {
    base_ms: 500,
    cap_ms: 30_000,
    max_retries: 3,
};
const DEFAULT_TRIM_MARGIN_PCT: u64 = 15;
const TRIM_MARGIN_PCT_MAX: u64 = 99;
const DEFAULT_MAX_OUTPUT_TOKENS: u64 = 8_192;

const CANNOT_RESOLVE_PROVIDER: &str = "cannot resolve provider; use provider:name";
const UNKNOWN_CONTEXT_WINDOW: &str =
    "unknown context window; set context_window in agent.runtime.models";
const WINDOW_EXCEEDS_OUTPUT: &str = "context_window must be greater than max_output_tokens";
const MATCHES_AGENT_MODEL: &str = "must match agent.model";
const GEMINI_ID_MAX_LEN: usize = 64;
const GEMINI_BARE_PREFIX: &str = "gemini-";
const GEMINI_LIVE_PREFIX: &str = "gemini-4-live";
const LIVE_API_ONLY: &str = "model is available on the Live API only, a realtime audio session; the SDK calls models one request at a time";
const API_RESPONSES: &str = "responses";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelTrait {
    EffortNone,
    ResponsesTools,
}

struct WindowRow {
    key: &'static str,
    context_window: u64,
    max_output_tokens: u64,
    model_trait: Option<ModelTrait>,
}

const fn anthropic_large(key: &'static str) -> WindowRow {
    WindowRow {
        key,
        context_window: 1_000_000,
        max_output_tokens: 128_000,
        model_trait: None,
    }
}

const fn anthropic_standard(key: &'static str) -> WindowRow {
    WindowRow {
        key,
        context_window: 200_000,
        max_output_tokens: 64_000,
        model_trait: None,
    }
}

const fn openai(key: &'static str, model_trait: ModelTrait) -> WindowRow {
    WindowRow {
        key,
        context_window: 1_050_000,
        max_output_tokens: 128_000,
        model_trait: Some(model_trait),
    }
}

const fn gemini(key: &'static str) -> WindowRow {
    WindowRow {
        key,
        context_window: 1_048_576,
        max_output_tokens: 65_536,
        model_trait: None,
    }
}

const ANTHROPIC_ROWS: [WindowRow; 11] = [
    anthropic_large("claude-fable-5"),
    anthropic_large("claude-opus-5"),
    anthropic_large("claude-sonnet-5"),
    anthropic_large("claude-haiku-5"),
    anthropic_large("claude-opus-4-6"),
    anthropic_large("claude-opus-4-7"),
    anthropic_large("claude-opus-4-8"),
    anthropic_large("claude-sonnet-4-6"),
    anthropic_standard("claude-opus-4-5"),
    anthropic_standard("claude-sonnet-4-5"),
    anthropic_standard("claude-haiku-4-5"),
];

const OPENAI_ROWS: [WindowRow; 7] = [
    openai("gpt-5.5", ModelTrait::EffortNone),
    openai("gpt-6-luna", ModelTrait::EffortNone),
    openai("gpt-6-astra", ModelTrait::ResponsesTools),
    openai("gpt-6.1-sol", ModelTrait::ResponsesTools),
    openai("gpt-6.1-terra", ModelTrait::ResponsesTools),
    openai("gpt-6.2-astra", ModelTrait::ResponsesTools),
    openai("gpt-6.2-sol", ModelTrait::ResponsesTools),
];

const GEMINI_ROWS: [WindowRow; 6] = [
    gemini("gemini-4-carbon"),
    gemini("gemini-4-neon"),
    gemini("gemini-4-hydrogen"),
    gemini("gemini-3.8-flash"),
    gemini("gemini-3.5-flash"),
    gemini("gemini-3.1-pro-preview"),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Runtime {
    pub budgets: Budgets,
    pub chain: Vec<ChainEntry>,
    pub retry: Retry,
    pub trim_margin_pct: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budgets {
    pub model_calls: u64,
    pub steps: u64,
    pub tool_calls_per_tool: u64,
    pub tokens: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    pub base_ms: u64,
    pub cap_ms: u64,
    pub max_retries: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainEntry {
    pub model: String,
    pub provider: Provider,
    pub context_window: u64,
    pub max_output_tokens: u64,
    pub api: Api,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Api {
    ProviderDefault,
    ChatEffortNone,
    Responses,
}

impl Runtime {
    pub(crate) fn to_value(&self) -> Value {
        let chain: Vec<Value> = self.chain.iter().map(ChainEntry::to_value).collect();
        json!({
            "budgets": self.budgets.to_value(),
            "chain": chain,
            "retry": {
                "base_ms": self.retry.base_ms,
                "cap_ms": self.retry.cap_ms,
                "max_retries": self.retry.max_retries,
            },
            "trim_margin_pct": self.trim_margin_pct,
        })
    }
}

impl Budgets {
    pub(crate) fn to_value(self) -> Value {
        let mut budgets = json!({
            "model_calls": self.model_calls,
            "steps": self.steps,
            "tool_calls_per_tool": self.tool_calls_per_tool,
        });
        if let Some(tokens) = self.tokens {
            budgets["tokens"] = tokens.into();
        }
        budgets
    }
}

impl ChainEntry {
    fn to_value(&self) -> Value {
        let mut entry = json!({
            "context_window": self.context_window,
            "max_output_tokens": self.max_output_tokens,
            "model": self.model,
            "provider": self.provider.wire_name(),
        });
        match self.api {
            Api::ProviderDefault => {}
            Api::ChatEffortNone => entry["reasoning_effort"] = REASONING_EFFORT_NONE.into(),
            Api::Responses => entry["api"] = API_RESPONSES.into(),
        }
        entry
    }
}

pub fn payload_depth(value: &Value) -> usize {
    let deepest_child =
        |children: &mut dyn Iterator<Item = &Value>| children.map(payload_depth).max().unwrap_or(0);
    match value {
        Value::Array(items) => 1 + deepest_child(&mut items.iter()),
        Value::Object(members) => 1 + deepest_child(&mut members.values()),
        _ => 0,
    }
}

pub(crate) fn check_payload_depth(value: &Value, path: &Path) -> Result<(), CoreError> {
    check_depth(payload_depth(value), path)
}

pub(crate) fn check_depth(depth: usize, path: &Path) -> Result<(), CoreError> {
    if depth > PAYLOAD_DEPTH_MAX {
        return Err(invalid_input(
            path,
            &format!("exceeds {PAYLOAD_DEPTH_MAX} nesting levels"),
        ));
    }
    Ok(())
}

pub fn parse_runtime(
    value: &Value,
    path: &Path,
    model: &str,
    has_tools: bool,
) -> Result<Runtime, CoreError> {
    let fields = Fields::of(value, path)?;
    let model_path = path.sibling("model");
    let head = HeadModel {
        written: model,
        path: &model_path,
    };
    if fields.optional("chain").is_some() {
        parse_resolved(&fields, &head)
    } else {
        resolve_input(&fields, &head, has_tools)
    }
}

struct HeadModel<'a> {
    written: &'a str,
    path: &'a Path<'a>,
}

#[derive(Clone, Copy)]
enum Form {
    Input,
    Resolved,
}

impl Form {
    fn default(self, value: u64) -> Option<u64> {
        match self {
            Form::Input => Some(value),
            Form::Resolved => None,
        }
    }

    fn section<'a>(
        self,
        fields: &Fields<'a>,
        key: &'static str,
    ) -> Result<Option<&'a Value>, CoreError> {
        match self {
            Form::Input => Ok(fields.optional(key)),
            Form::Resolved => fields.required(key).map(Some),
        }
    }
}

fn resolve_input(fields: &Fields, head: &HeadModel, has_tools: bool) -> Result<Runtime, CoreError> {
    fields.reject_unknown(&["budgets", "fallback", "models", "retry", "trim_margin_pct"])?;
    let budgets = parse_budgets(fields, Form::Input)?;
    let fallback_path = fields.path.key("fallback");
    let fallback = parse_fallback(fields, &fallback_path)?;
    let models_path = fields.path.key("models");
    let models = parse_models(fields, &models_path)?;
    let retry = parse_retry(fields, Form::Input)?;
    let trim_margin_pct = parse_trim_margin_pct(fields, Form::Input)?;
    let written = std::iter::once((head.written, head.path))
        .chain(fallback.iter().map(|(model, path)| (*model, path)));
    let chain = written
        .map(|(model, path)| {
            let settings = ModelSettings::lookup(&models, model);
            resolve_entry(model, settings, has_tools).map_err(|problem| match problem {
                EntryProblem::AtModel(problem) => invalid_input(path, &problem),
                EntryProblem::AtSettings(problem) => {
                    invalid_input(&models_path.key(model), problem)
                }
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Runtime {
        budgets,
        chain,
        retry,
        trim_margin_pct,
    })
}

fn parse_resolved(fields: &Fields, head: &HeadModel) -> Result<Runtime, CoreError> {
    fields.reject_unknown(&["budgets", "chain", "retry", "trim_margin_pct"])?;
    let budgets = parse_budgets(fields, Form::Resolved)?;
    let chain_path = fields.path.key("chain");
    let chain = fields
        .array("chain")?
        .iter()
        .enumerate()
        .map(|(index, entry)| parse_chain_entry(entry, &chain_path.index(index)))
        .collect::<Result<Vec<_>, _>>()?;
    let Some(first) = chain.first() else {
        return Err(invalid_input(&chain_path, "must not be empty"));
    };
    let (provider, model) =
        route(head.written).ok_or_else(|| invalid_input(head.path, CANNOT_RESOLVE_PROVIDER))?;
    let first_path = chain_path.index(0);
    if first.provider != provider {
        return Err(invalid_input(
            &first_path.key("provider"),
            MATCHES_AGENT_MODEL,
        ));
    }
    if first.model != model {
        return Err(invalid_input(&first_path.key("model"), MATCHES_AGENT_MODEL));
    }
    Ok(Runtime {
        budgets,
        chain,
        retry: parse_retry(fields, Form::Resolved)?,
        trim_margin_pct: parse_trim_margin_pct(fields, Form::Resolved)?,
    })
}

pub(crate) fn parse_input_budgets(fields: &Fields) -> Result<Budgets, CoreError> {
    parse_budgets(fields, Form::Input)
}

fn parse_budgets(fields: &Fields, form: Form) -> Result<Budgets, CoreError> {
    let Some(value) = form.section(fields, "budgets")? else {
        return Ok(DEFAULT_BUDGETS);
    };
    let path = fields.path.key("budgets");
    let budgets = Fields::of(value, &path)?;
    budgets.reject_unknown(&["model_calls", "steps", "tokens", "tool_calls_per_tool"])?;
    let positive = |key, default| at_least(&budgets, key, form.default(default), 1);
    Ok(Budgets {
        model_calls: positive("model_calls", DEFAULT_BUDGETS.model_calls)?,
        steps: positive("steps", DEFAULT_BUDGETS.steps)?,
        tool_calls_per_tool: positive("tool_calls_per_tool", DEFAULT_BUDGETS.tool_calls_per_tool)?,
        tokens: match budgets.optional("tokens") {
            Some(_) => Some(at_least(&budgets, "tokens", None, 1)?),
            None => None,
        },
    })
}

fn parse_retry(fields: &Fields, form: Form) -> Result<Retry, CoreError> {
    let Some(value) = form.section(fields, "retry")? else {
        return Ok(DEFAULT_RETRY);
    };
    let path = fields.path.key("retry");
    let retry = Fields::of(value, &path)?;
    retry.reject_unknown(&["base_ms", "cap_ms", "max_retries"])?;
    let base_ms = at_least(&retry, "base_ms", form.default(DEFAULT_RETRY.base_ms), 1)?;
    let cap_ms = at_least(&retry, "cap_ms", form.default(DEFAULT_RETRY.cap_ms), 0)?;
    if cap_ms < base_ms {
        return Err(invalid_input(
            &path.key("cap_ms"),
            "must be at least base_ms",
        ));
    }
    Ok(Retry {
        base_ms,
        cap_ms,
        max_retries: at_least(
            &retry,
            "max_retries",
            form.default(DEFAULT_RETRY.max_retries),
            0,
        )?,
    })
}

fn parse_trim_margin_pct(fields: &Fields, form: Form) -> Result<u64, CoreError> {
    let margin = at_least(
        fields,
        "trim_margin_pct",
        form.default(DEFAULT_TRIM_MARGIN_PCT),
        0,
    )?;
    if margin > TRIM_MARGIN_PCT_MAX {
        return Err(invalid_input(
            &fields.path.key("trim_margin_pct"),
            &format!("must be at most {TRIM_MARGIN_PCT_MAX}"),
        ));
    }
    Ok(margin)
}

fn at_least(
    fields: &Fields,
    key: &'static str,
    default: Option<u64>,
    minimum: u64,
) -> Result<u64, CoreError> {
    let value = match (fields.optional(key), default) {
        (None, Some(default)) => return Ok(default),
        _ => fields.u64(key)?,
    };
    if value < minimum {
        return Err(invalid_input(
            &fields.path.key(key),
            &format!("must be at least {minimum}"),
        ));
    }
    Ok(value)
}

fn parse_fallback<'a>(
    fields: &Fields<'a>,
    path: &'a Path<'a>,
) -> Result<Vec<(&'a str, Path<'a>)>, CoreError> {
    if fields.optional("fallback").is_none() {
        return Ok(Vec::new());
    }
    fields
        .array("fallback")?
        .iter()
        .enumerate()
        .map(|(index, model)| {
            let model_path = path.index(index);
            match model.as_str() {
                None => Err(invalid_input(&model_path, "must be a string")),
                Some("") => Err(invalid_input(&model_path, "must not be empty")),
                Some(model) => Ok((model, model_path)),
            }
        })
        .collect()
}

#[derive(Clone, Copy, Default)]
struct ModelSettings {
    context_window: Option<u64>,
    max_output_tokens: Option<u64>,
}

impl ModelSettings {
    fn lookup(models: &BTreeMap<&str, ModelSettings>, model: &str) -> ModelSettings {
        models.get(model).copied().unwrap_or_default()
    }
}

fn parse_models<'a>(
    fields: &Fields<'a>,
    path: &Path,
) -> Result<BTreeMap<&'a str, ModelSettings>, CoreError> {
    let Some(value) = fields.optional("models") else {
        return Ok(BTreeMap::new());
    };
    let models = value
        .as_object()
        .ok_or_else(|| invalid_input(path, "must be an object"))?;
    models
        .iter()
        .map(|(model, settings)| {
            let settings_path = path.key(model);
            let settings = Fields::of(settings, &settings_path)?;
            settings.reject_unknown(&["context_window", "max_output_tokens"])?;
            let optional_count = |key| match settings.optional(key) {
                Some(_) => at_least(&settings, key, None, 1).map(Some),
                None => Ok(None),
            };
            Ok((
                model.as_str(),
                ModelSettings {
                    context_window: optional_count("context_window")?,
                    max_output_tokens: optional_count("max_output_tokens")?,
                },
            ))
        })
        .collect()
}

enum EntryProblem {
    AtModel(String),
    AtSettings(&'static str),
}

fn resolve_entry(
    written: &str,
    settings: ModelSettings,
    has_tools: bool,
) -> Result<ChainEntry, EntryProblem> {
    let (provider, model) =
        route(written).ok_or_else(|| EntryProblem::AtModel(CANNOT_RESOLVE_PROVIDER.to_owned()))?;
    if let Some(problem) = model_id_problem(provider, model) {
        return Err(EntryProblem::AtModel(problem));
    }
    let row = window_row(provider, model);
    let context_window = settings
        .context_window
        .or(row.map(|row| row.context_window))
        .ok_or_else(|| EntryProblem::AtModel(UNKNOWN_CONTEXT_WINDOW.to_owned()))?;
    let max_output_tokens = settings.max_output_tokens.unwrap_or_else(|| {
        row.map_or(DEFAULT_MAX_OUTPUT_TOKENS, |row| {
            row.max_output_tokens.min(DEFAULT_MAX_OUTPUT_TOKENS)
        })
    });
    if context_window <= max_output_tokens {
        return Err(EntryProblem::AtSettings(WINDOW_EXCEEDS_OUTPUT));
    }
    let model_trait = row.and_then(|row| row.model_trait).filter(|_| has_tools);
    let api = match (provider, model_trait) {
        (Provider::OpenAi, Some(ModelTrait::ResponsesTools)) => Api::Responses,
        (_, Some(ModelTrait::EffortNone)) => Api::ChatEffortNone,
        _ => Api::ProviderDefault,
    };
    Ok(ChainEntry {
        model: model.to_owned(),
        provider,
        context_window,
        max_output_tokens,
        api,
    })
}

fn route(written: &str) -> Option<(Provider, &str)> {
    let prefixed = Provider::ALL.into_iter().find_map(|provider| {
        written
            .strip_prefix(provider.wire_name())?
            .strip_prefix(':')
            .map(|model| (provider, model))
    });
    let (provider, model) =
        prefixed.or_else(|| bare_provider(written).map(|provider| (provider, written)))?;
    (!model.is_empty()).then_some((provider, model))
}

fn bare_provider(model: &str) -> Option<Provider> {
    let is_o_series = model
        .strip_prefix('o')
        .and_then(|rest| rest.bytes().next())
        .is_some_and(|byte| byte.is_ascii_digit());
    if model.starts_with("gpt-") || is_o_series {
        Some(Provider::OpenAi)
    } else if model.starts_with("claude-") {
        Some(Provider::Anthropic)
    } else if model.starts_with(GEMINI_BARE_PREFIX) {
        Some(Provider::Gemini)
    } else {
        None
    }
}

fn model_id_problem(provider: Provider, model: &str) -> Option<String> {
    if provider != Provider::Gemini {
        return None;
    }
    if !is_gemini_id(model) {
        return Some(format!(
            "Gemini model id must be 1 to {GEMINI_ID_MAX_LEN} characters of a-z 0-9 . -"
        ));
    }
    model
        .starts_with(GEMINI_LIVE_PREFIX)
        .then(|| LIVE_API_ONLY.to_owned())
}

fn is_gemini_id(model: &str) -> bool {
    (1..=GEMINI_ID_MAX_LEN).contains(&model.len())
        && model.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'.' || byte == b'-'
        })
}

fn window_row(provider: Provider, model: &str) -> Option<&'static WindowRow> {
    match provider {
        Provider::Anthropic => longest_matching_row(&ANTHROPIC_ROWS, model, is_family_member),
        Provider::OpenAi => longest_matching_row(&OPENAI_ROWS, model, is_exact_or_dated),
        Provider::Gemini => longest_matching_row(&GEMINI_ROWS, model, str::eq),
        Provider::Local => None,
    }
}

fn longest_matching_row(
    rows: &'static [WindowRow],
    model: &str,
    matches: fn(&str, &str) -> bool,
) -> Option<&'static WindowRow> {
    rows.iter()
        .filter(|row| matches(model, row.key))
        .max_by_key(|row| row.key.len())
}

fn is_family_member(model: &str, key: &str) -> bool {
    model
        .strip_prefix(key)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('-'))
}

fn is_exact_or_dated(model: &str, key: &str) -> bool {
    model
        .strip_prefix(key)
        .is_some_and(|rest| rest.is_empty() || is_date_suffix(rest))
}

fn is_date_suffix(text: &str) -> bool {
    const DASH_POSITIONS: [usize; 3] = [0, 5, 8];
    const LENGTH: usize = "-YYYY-MM-DD".len();
    text.len() == LENGTH
        && text.bytes().enumerate().all(|(position, byte)| {
            if DASH_POSITIONS.contains(&position) {
                byte == b'-'
            } else {
                byte.is_ascii_digit()
            }
        })
}

fn parse_chain_entry(value: &Value, path: &Path) -> Result<ChainEntry, CoreError> {
    let entry = Fields::of(value, path)?;
    entry.reject_unknown(&[
        "api",
        "context_window",
        "max_output_tokens",
        "model",
        "provider",
        "reasoning_effort",
    ])?;
    let context_window = entry.u64("context_window")?;
    let max_output_tokens = at_least(&entry, "max_output_tokens", None, 1)?;
    if context_window <= max_output_tokens {
        return Err(invalid_input(
            &path.key("context_window"),
            WINDOW_EXCEEDS_OUTPUT,
        ));
    }
    let provider = Provider::from_wire_name(entry.string("provider")?)
        .ok_or_else(|| invalid_input(&path.key("provider"), Provider::RULE))?;
    let model = entry.non_empty_string("model")?;
    if let Some(problem) = model_id_problem(provider, model) {
        return Err(invalid_input(&path.key("model"), &problem));
    }
    let api = parse_api(&entry, provider)?;
    Ok(ChainEntry {
        model: model.to_owned(),
        provider,
        context_window,
        max_output_tokens,
        api,
    })
}

fn parse_api(entry: &Fields, provider: Provider) -> Result<Api, CoreError> {
    let api_path = entry.path.key("api");
    let reasoning_effort_path = entry.path.key("reasoning_effort");
    let reasoning_effort = entry.optional_string("reasoning_effort")?;
    let Some(api) = entry.optional_string("api")? else {
        return match reasoning_effort {
            None => Ok(Api::ProviderDefault),
            Some(REASONING_EFFORT_NONE) => Ok(Api::ChatEffortNone),
            Some(_) => Err(invalid_input(&reasoning_effort_path, "must be none")),
        };
    };
    if api != API_RESPONSES {
        return Err(invalid_input(&api_path, "must be responses"));
    }
    if provider != Provider::OpenAi {
        return Err(invalid_input(&api_path, "needs provider openai"));
    }
    if reasoning_effort.is_some() {
        return Err(invalid_input(
            &reasoning_effort_path,
            "is not used with api responses",
        ));
    }
    Ok(Api::Responses)
}
