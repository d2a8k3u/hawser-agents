use std::collections::BTreeMap;

use hawser_agents_core::codec::{Class, Failure};
use hawser_agents_core::policy::{
    Footprint, Next, Position, Ratio, Reason, StopReason, Trim, Used, after_failure, budget_stop,
    estimate, limit, tool_cap_hit, trim,
};
use hawser_agents_core::runtime::{Budgets, Retry};

const DEFAULT_RETRY: Retry = Retry {
    base_ms: 500,
    cap_ms: 30_000,
    max_retries: 3,
};
const HALF_RANDOM: u32 = 1 << 31;

fn failure(class: Class) -> Failure {
    Failure {
        class,
        status: None,
        code: None,
        retry_after_ms: None,
        usage: None,
    }
}

fn failure_with_retry_after(class: Class, retry_after_ms: u64) -> Failure {
    Failure {
        retry_after_ms: Some(retry_after_ms),
        ..failure(class)
    }
}

fn at(model: usize, retries: u64) -> Position {
    Position { model, retries }
}

fn advance(position: Position, next: Next) -> Option<Position> {
    match next {
        Next::Retry { .. } => Some(at(position.model, position.retries + 1)),
        Next::Fallback { model } => Some(at(model, 0)),
        Next::Suspend(_) => None,
    }
}

fn run_until_suspended(
    retry: &Retry,
    chain_len: usize,
    failure: &Failure,
    random: u32,
) -> Vec<Next> {
    let mut decisions = Vec::new();
    let mut position = Some(at(0, 0));
    while let Some(current) = position {
        let next = after_failure(retry, chain_len, current, failure, random);
        decisions.push(next);
        position = advance(current, next);
    }
    decisions
}

#[test]
fn retries_then_fallback_then_exhausted() {
    let retries_at_half_random = [
        Next::Retry { delay_ms: 250 },
        Next::Retry { delay_ms: 500 },
        Next::Retry { delay_ms: 1_000 },
    ];
    let mut expected = Vec::new();
    expected.extend(retries_at_half_random);
    expected.push(Next::Fallback { model: 1 });
    expected.extend(retries_at_half_random);
    expected.push(Next::Fallback { model: 2 });
    expected.extend(retries_at_half_random);
    expected.push(Next::Suspend(Reason::ModelsExhausted));

    let decisions =
        run_until_suspended(&DEFAULT_RETRY, 3, &failure(Class::Overloaded), HALF_RANDOM);

    assert_eq!(decisions, expected);
}

#[test]
fn jitter_bounds() {
    let many_retries = Retry {
        max_retries: 100,
        ..DEFAULT_RETRY
    };
    let cases = [
        (0, 0, 0),
        (0, u32::MAX, 499),
        (5, u32::MAX, 15_999),
        (6, u32::MAX, 29_999),
        (63, u32::MAX, 29_999),
        (64, u32::MAX, 29_999),
        (70, u32::MAX, 29_999),
    ];
    for (retries, random, delay_ms) in cases {
        assert_eq!(
            after_failure(
                &many_retries,
                1,
                at(0, retries),
                &failure(Class::ServerError),
                random
            ),
            Next::Retry { delay_ms },
            "retries {retries}, random {random}"
        );
    }
}

#[test]
fn retry_after_honoured_and_over_cap_exhausts() {
    let cases = [
        (at(0, 0), 2_000, Next::Retry { delay_ms: 2_000 }),
        (at(0, 0), 30_000, Next::Retry { delay_ms: 30_000 }),
        (at(0, 0), 31_000, Next::Fallback { model: 1 }),
        (at(2, 0), 31_000, Next::Suspend(Reason::ModelsExhausted)),
    ];
    for (position, retry_after_ms, expected) in cases {
        let rate_limited = failure_with_retry_after(Class::RateLimited, retry_after_ms);
        assert_eq!(
            after_failure(&DEFAULT_RETRY, 3, position, &rate_limited, HALF_RANDOM),
            expected,
            "retry_after_ms {retry_after_ms} at {position:?}"
        );
    }
}

#[test]
fn rejected_and_invalid_response_suspend_now() {
    let cases = [
        (Class::Rejected, Reason::ProviderRejected),
        (Class::InvalidResponse, Reason::ProviderResponseInvalid),
    ];
    for (class, reason) in cases {
        assert_eq!(
            after_failure(&DEFAULT_RETRY, 3, at(0, 0), &failure(class), HALF_RANDOM),
            Next::Suspend(reason)
        );
    }
}

#[test]
fn refused_falls_back_then_suspends_refused() {
    let decisions = run_until_suspended(&DEFAULT_RETRY, 2, &failure(Class::Refused), HALF_RANDOM);

    assert_eq!(
        decisions,
        [Next::Fallback { model: 1 }, Next::Suspend(Reason::Refused)]
    );
}

#[test]
fn context_overflow_retries_same_model() {
    assert_eq!(
        after_failure(
            &DEFAULT_RETRY,
            2,
            at(0, 0),
            &failure(Class::ContextOverflow),
            0
        ),
        Next::Retry { delay_ms: 0 }
    );
}

#[test]
fn worst_case_delay_sum() {
    let worst_cases = [
        failure(Class::Timeout),
        failure_with_retry_after(Class::RateLimited, DEFAULT_RETRY.cap_ms),
    ];
    for worst in worst_cases {
        let total_delay_ms: u64 = run_until_suspended(&DEFAULT_RETRY, 1, &worst, u32::MAX)
            .iter()
            .map(|next| match next {
                Next::Retry { delay_ms } => *delay_ms,
                _ => 0,
            })
            .sum();

        assert!(
            total_delay_ms <= 3 * 30_000,
            "{worst:?} waits {total_delay_ms} ms"
        );
    }
}

#[test]
fn budget_stop_each_kind_in_order() {
    let budgets = Budgets {
        model_calls: 50,
        steps: 25,
        tool_calls_per_tool: 20,
        tokens: Some(100),
    };
    let unlimited_tokens = Budgets {
        tokens: None,
        ..budgets
    };
    let used = |steps, model_calls, tokens| Used {
        steps,
        model_calls,
        tokens,
    };
    let cases = [
        (budgets, used(24, 49, 99), None),
        (budgets, used(25, 50, 100), Some(StopReason::BudgetSteps)),
        (
            budgets,
            used(24, 50, 100),
            Some(StopReason::BudgetModelCalls),
        ),
        (budgets, used(24, 49, 100), Some(StopReason::BudgetTokens)),
        (unlimited_tokens, used(24, 49, u64::MAX), None),
    ];
    for (budgets, used, expected) in cases {
        assert_eq!(
            budget_stop(&budgets, &used),
            expected,
            "{budgets:?} {used:?}"
        );
    }
}

#[test]
fn tool_cap_counts_dispatched_plus_reply() {
    let budgets = Budgets {
        model_calls: 50,
        steps: 25,
        tool_calls_per_tool: 2,
        tokens: None,
    };
    let dispatched = BTreeMap::from([("a".to_owned(), 1)]);

    assert_eq!(
        tool_cap_hit(&budgets, &dispatched, &["a", "b", "a"]),
        Some("a".to_owned())
    );
    assert_eq!(tool_cap_hit(&budgets, &dispatched, &["a", "b"]), None);
    assert_eq!(
        tool_cap_hit(&budgets, &dispatched, &["b", "b", "b", "a", "a"]),
        Some("b".to_owned())
    );
}

#[test]
fn estimate_ceil_and_calibration() {
    let calibrated = Ratio::calibrated(300, 1_200).expect("tokens and bytes are positive");

    assert_eq!(estimate(10, Ratio::START), 4);
    assert_eq!(estimate(9, Ratio::START), 3);
    assert_eq!(estimate(1_200, calibrated), 300);
    assert_eq!(estimate(1_201, calibrated), 301);
    assert_eq!(Ratio::calibrated(0, 1_200), None);
    assert_eq!(Ratio::calibrated(300, 0), None);
}

#[test]
fn inflation_compounds_and_saturates() {
    assert_eq!(estimate(1_600, Ratio::START.inflated(2)), 834);
    assert_eq!(estimate(1, Ratio::START.inflated(200)), u64::MAX);
    assert_eq!(estimate(0, Ratio::START.inflated(200)), 0);
    assert_eq!(
        estimate(u64::MAX, Ratio::START.inflated(0)),
        6_148_914_691_236_517_205
    );
}

#[test]
fn limit_matches_openai_default() {
    assert_eq!(limit(1_050_000, 8_192, 15), 885_536);
    assert_eq!(limit(8_192, 10_000, 15), 0);
    assert_eq!(limit(u64::MAX, 0, 0), u64::MAX);
}

#[test]
fn trim_at_window_fill() {
    let limit_tokens = 1_000;
    let fixed_bytes = 600;
    let cases: [(&[u64], Trim); 4] = [
        (&[300, 300, 300], Trim::Keep),
        (&[700, 700, 700], Trim::Keep),
        (&[800, 800, 800], Trim::Keep),
        (&[1_300, 1_300, 1_300], Trim::Drop(2)),
    ];
    for (groups, expected) in cases {
        assert_eq!(
            trim(
                limit_tokens,
                Footprint::plain(fixed_bytes),
                &plain(groups),
                Ratio::START
            ),
            expected,
            "groups {groups:?}"
        );
    }
}

fn plain(groups: &[u64]) -> Vec<Footprint> {
    groups.iter().copied().map(Footprint::plain).collect()
}

fn stripped(whole: u64, without_opaque: u64) -> Footprint {
    Footprint {
        whole,
        without_opaque,
    }
}

#[test]
fn trim_drops_the_fewest_groups_that_fit_once_opaque_parts_are_stripped() {
    let cases: [(Footprint, &[Footprint], Trim); 5] = [
        (
            Footprint::plain(1_000),
            &[stripped(1_500, 700); 3],
            Trim::Drop(1),
        ),
        (
            Footprint::plain(1_000),
            &[stripped(1_500, 1_000); 2],
            Trim::Drop(0),
        ),
        (stripped(5_000, 3_000), &[], Trim::Drop(0)),
        (
            stripped(5_000, 2_901),
            &[Footprint::plain(100)],
            Trim::Drop(1),
        ),
        (stripped(5_000, 3_001), &[], Trim::TooLarge),
    ];
    for (fixed, groups, expected) in cases {
        assert_eq!(
            trim(1_000, fixed, groups, Ratio::START),
            expected,
            "fixed {fixed:?} groups {groups:?}"
        );
    }
}

#[test]
fn trim_drops_every_group_when_only_fixed_fits() {
    assert_eq!(
        trim(
            1_000,
            Footprint::plain(3_000),
            &plain(&[1, 1]),
            Ratio::START
        ),
        Trim::Drop(2)
    );
}

#[test]
fn trim_too_large_when_fixed_alone_exceeds() {
    assert_eq!(
        trim(
            1_000,
            Footprint::plain(3_001),
            &plain(&[1, 1]),
            Ratio::START
        ),
        Trim::TooLarge
    );
    assert_eq!(
        trim(1_000, Footprint::plain(3_001), &[], Ratio::START),
        Trim::TooLarge
    );
}

const UNKNOWN_WIRE_NAME: &str = "nope";

#[test]
fn wire_names_round_trip() {
    let reasons = [
        Reason::ModelsExhausted,
        Reason::ProviderRejected,
        Reason::ProviderResponseInvalid,
        Reason::Refused,
    ];
    let stop_reasons = [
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

    for reason in reasons {
        assert_eq!(Reason::from_wire_name(reason.wire_name()), Some(reason));
    }
    for reason in stop_reasons {
        assert_eq!(StopReason::from_wire_name(reason.wire_name()), Some(reason));
    }
    assert_eq!(Reason::from_wire_name(UNKNOWN_WIRE_NAME), None);
    assert_eq!(StopReason::from_wire_name(UNKNOWN_WIRE_NAME), None);
}
