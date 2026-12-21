use std::collections::BTreeMap;
use std::ops::Add;

use crate::codec::{Class, Failure};
use crate::protocol::Spent;
use crate::runtime::{Budgets, Retry};

const OVERFLOW_GROWTH_NUM: u128 = 5;
const OVERFLOW_GROWTH_DEN: u128 = 4;
const PERCENT: u64 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub model: usize,
    pub retries: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    Retry { delay_ms: u64 },
    Fallback { model: usize },
    Suspend(Reason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    ModelsExhausted,
    ProviderRejected,
    ProviderResponseInvalid,
    Refused,
}

impl Reason {
    const ALL: [Reason; 4] = [
        Reason::ModelsExhausted,
        Reason::ProviderRejected,
        Reason::ProviderResponseInvalid,
        Reason::Refused,
    ];

    pub fn wire_name(self) -> &'static str {
        match self {
            Reason::ModelsExhausted => "models_exhausted",
            Reason::ProviderRejected => "provider_rejected",
            Reason::ProviderResponseInvalid => "provider_response_invalid",
            Reason::Refused => "refused",
        }
    }

    pub fn from_wire_name(name: &str) -> Option<Reason> {
        Reason::ALL
            .into_iter()
            .find(|reason| reason.wire_name() == name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    BudgetSteps,
    BudgetModelCalls,
    BudgetTokens,
    BudgetToolCalls,
    ContextTooLarge,
    OutputTruncated,
    Closed,
    RedactionFailed,
    HandoffLimit,
    StepFailed,
}

impl StopReason {
    const ALL: [StopReason; 10] = [
        StopReason::BudgetSteps,
        StopReason::BudgetModelCalls,
        StopReason::BudgetTokens,
        StopReason::BudgetToolCalls,
        StopReason::ContextTooLarge,
        StopReason::OutputTruncated,
        StopReason::Closed,
        StopReason::RedactionFailed,
        StopReason::HandoffLimit,
        StopReason::StepFailed,
    ];

    pub fn wire_name(self) -> &'static str {
        match self {
            StopReason::BudgetSteps => "budget_steps",
            StopReason::BudgetModelCalls => "budget_model_calls",
            StopReason::BudgetTokens => "budget_tokens",
            StopReason::BudgetToolCalls => "budget_tool_calls",
            StopReason::ContextTooLarge => "context_too_large",
            StopReason::OutputTruncated => "output_truncated",
            StopReason::Closed => "closed",
            StopReason::RedactionFailed => "redaction_failed",
            StopReason::HandoffLimit => "handoff_limit",
            StopReason::StepFailed => "step_failed",
        }
    }

    pub fn from_wire_name(name: &str) -> Option<StopReason> {
        StopReason::ALL
            .into_iter()
            .find(|reason| reason.wire_name() == name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Used {
    pub steps: u64,
    pub model_calls: u64,
    pub tokens: u64,
}

impl Used {
    pub(crate) fn plus(self, spent: &Spent) -> Used {
        Used {
            steps: self.steps.saturating_add(spent.steps),
            model_calls: self.model_calls.saturating_add(spent.model_calls),
            tokens: self.tokens.saturating_add(spent.tokens),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ratio {
    num: u128,
    den: u128,
}

impl Ratio {
    pub const START: Ratio = Ratio { num: 1, den: 3 };
    const UNBOUNDED: Ratio = Ratio {
        num: u128::MAX,
        den: 1,
    };

    pub fn calibrated(input_tokens: u64, request_bytes: u64) -> Option<Ratio> {
        if input_tokens == 0 || request_bytes == 0 {
            return None;
        }
        Some(Ratio {
            num: u128::from(input_tokens),
            den: u128::from(request_bytes),
        })
    }

    pub fn inflated(self, overflows: u64) -> Ratio {
        let Ok(exponent) = u32::try_from(overflows) else {
            return Ratio::UNBOUNDED;
        };
        let num = OVERFLOW_GROWTH_NUM
            .checked_pow(exponent)
            .and_then(|growth| self.num.checked_mul(growth));
        let den = OVERFLOW_GROWTH_DEN
            .checked_pow(exponent)
            .and_then(|growth| self.den.checked_mul(growth));
        match (num, den) {
            (Some(num), Some(den)) => Ratio { num, den },
            _ => Ratio::UNBOUNDED,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Footprint {
    pub whole: u64,
    pub without_opaque: u64,
}

impl Footprint {
    pub fn plain(bytes: u64) -> Footprint {
        Footprint {
            whole: bytes,
            without_opaque: bytes,
        }
    }
}

impl Add for Footprint {
    type Output = Footprint;

    fn add(self, other: Footprint) -> Footprint {
        Footprint {
            whole: self.whole + other.whole,
            without_opaque: self.without_opaque + other.without_opaque,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trim {
    Keep,
    Drop(usize),
    TooLarge,
}

pub fn after_failure(
    retry: &Retry,
    chain_len: usize,
    at: Position,
    failure: &Failure,
    random: u32,
) -> Next {
    match failure.class {
        Class::Rejected => Next::Suspend(Reason::ProviderRejected),
        Class::InvalidResponse => Next::Suspend(Reason::ProviderResponseInvalid),
        Class::Refused => fallback_or_suspend(chain_len, at.model, Reason::Refused),
        Class::RateLimited
        | Class::Overloaded
        | Class::ServerError
        | Class::Timeout
        | Class::Conflict
        | Class::Connection
        | Class::ContextOverflow => after_retryable(retry, chain_len, at, failure, random),
    }
}

fn after_retryable(
    retry: &Retry,
    chain_len: usize,
    at: Position,
    failure: &Failure,
    random: u32,
) -> Next {
    let retry_after_over_cap = failure
        .retry_after_ms
        .is_some_and(|retry_after_ms| retry_after_ms > retry.cap_ms);
    if retry_after_over_cap || at.retries >= retry.max_retries {
        return fallback_or_suspend(chain_len, at.model, Reason::ModelsExhausted);
    }
    let delay_ms = failure
        .retry_after_ms
        .unwrap_or_else(|| jittered_backoff_ms(retry, at.retries, random));
    Next::Retry { delay_ms }
}

fn fallback_or_suspend(chain_len: usize, model: usize, exhausted: Reason) -> Next {
    let next_model = model.saturating_add(1);
    if next_model < chain_len {
        Next::Fallback { model: next_model }
    } else {
        Next::Suspend(exhausted)
    }
}

fn jittered_backoff_ms(retry: &Retry, retries: u64, random: u32) -> u64 {
    let cap = u128::from(retry.cap_ms);
    let backoff = match u32::try_from(retries) {
        Ok(shift) if shift < u64::BITS => cap.min(u128::from(retry.base_ms) << shift),
        _ => cap,
    };
    let jittered = (backoff * u128::from(random)) >> u32::BITS;
    u64::try_from(jittered).unwrap_or(retry.cap_ms)
}

pub fn admit(in_flight: usize, cap: usize, waiting: usize) -> usize {
    waiting.min(cap.saturating_sub(in_flight))
}

pub fn budget_stop(budgets: &Budgets, used: &Used) -> Option<StopReason> {
    if used.steps >= budgets.steps {
        return Some(StopReason::BudgetSteps);
    }
    if used.model_calls >= budgets.model_calls {
        return Some(StopReason::BudgetModelCalls);
    }
    let tokens_spent = budgets.tokens.is_some_and(|cap| used.tokens >= cap);
    tokens_spent.then_some(StopReason::BudgetTokens)
}

pub fn tool_cap_hit(
    budgets: &Budgets,
    dispatched: &BTreeMap<String, u64>,
    calls: &[&str],
) -> Option<String> {
    let mut in_reply: BTreeMap<&str, u64> = BTreeMap::new();
    for &tool in calls {
        let count = in_reply.entry(tool).or_default();
        *count = count.saturating_add(1);
    }
    calls
        .iter()
        .find(|&&tool| {
            let before = dispatched.get(tool).copied().unwrap_or(0);
            let total = before.saturating_add(in_reply.get(tool).copied().unwrap_or(0));
            total > budgets.tool_calls_per_tool
        })
        .map(|&tool| tool.to_owned())
}

pub fn estimate(bytes: u64, ratio: Ratio) -> u64 {
    estimate_tokens(u128::from(bytes), ratio)
}

fn estimate_tokens(bytes: u128, ratio: Ratio) -> u64 {
    bytes
        .checked_mul(ratio.num)
        .map(|scaled| scaled.div_ceil(ratio.den))
        .and_then(|tokens| u64::try_from(tokens).ok())
        .unwrap_or(u64::MAX)
}

pub fn limit(context_window: u64, max_output: u64, margin_pct: u64) -> u64 {
    let input_room = u128::from(context_window.saturating_sub(max_output));
    let kept_pct = u128::from(PERCENT.saturating_sub(margin_pct));
    let limit = input_room * kept_pct / u128::from(PERCENT);
    u64::try_from(limit).unwrap_or(u64::MAX)
}

pub fn trim(limit: u64, fixed: Footprint, groups: &[Footprint], ratio: Ratio) -> Trim {
    let fits = |bytes: u128| estimate_tokens(bytes, ratio) <= limit;
    let total = |size: fn(&Footprint) -> u64| {
        groups.iter().fold(u128::from(size(&fixed)), |sum, group| {
            sum + u128::from(size(group))
        })
    };
    if fits(total(|footprint| footprint.whole)) {
        return Trim::Keep;
    }
    let mut kept_bytes = total(|footprint| footprint.without_opaque);
    for (dropped, group) in groups.iter().enumerate() {
        if fits(kept_bytes) {
            return Trim::Drop(dropped);
        }
        kept_bytes -= u128::from(group.without_opaque);
    }
    if fits(kept_bytes) {
        Trim::Drop(groups.len())
    } else {
        Trim::TooLarge
    }
}
