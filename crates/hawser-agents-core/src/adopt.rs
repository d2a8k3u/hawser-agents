use crate::history::History;
use crate::journal::Decision;
use crate::policy::{Next, Position, StopReason};
use crate::runtime::{Budgets, Runtime};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate {
    Stop(StopReason),
    Trim(usize),
    Fits,
}

pub(crate) fn gate(
    recorded: Option<&Decision>,
    history: &History,
    budgets: &Budgets,
) -> Option<Gate> {
    match recorded? {
        Decision::Stopped(reason) => {
            gate_can_stop_for(*reason, budgets).then_some(Gate::Stop(*reason))
        }
        Decision::HistoryTrimmed {
            dropped,
            from_seq,
            to_seq,
        } => history
            .recorded_trim(*dropped, *from_seq, *to_seq)
            .map(Gate::Trim),
        Decision::ModelCalled { .. } => Some(Gate::Fits),
        Decision::Suspended(_) | Decision::Other => None,
    }
}

fn gate_can_stop_for(reason: StopReason, budgets: &Budgets) -> bool {
    match reason {
        StopReason::BudgetSteps | StopReason::BudgetModelCalls | StopReason::ContextTooLarge => {
            true
        }
        StopReason::BudgetTokens => budgets.tokens.is_some(),
        StopReason::BudgetToolCalls
        | StopReason::OutputTruncated
        | StopReason::Closed
        | StopReason::RedactionFailed
        | StopReason::HandoffLimit
        | StopReason::StepFailed => false,
    }
}

pub(crate) fn after_failure(
    recorded: &[Decision],
    at: Position,
    runtime: &Runtime,
) -> Option<Next> {
    recorded
        .iter()
        .find_map(|decision| match decision {
            Decision::Suspended(reason) => Some(Some(Next::Suspend(*reason))),
            Decision::ModelCalled {
                attempt,
                delay_ms,
                model,
            } => Some(after_recorded_call(
                *attempt,
                *delay_ms,
                model.as_deref(),
                at,
                runtime,
            )),
            Decision::HistoryTrimmed { .. } | Decision::Stopped(_) | Decision::Other => None,
        })
        .flatten()
}

fn after_recorded_call(
    attempt: Option<u64>,
    delay_ms: Option<u64>,
    model: Option<&str>,
    at: Position,
    runtime: &Runtime,
) -> Option<Next> {
    let attempt = attempt?;
    let model = model?;
    let is_chain_model = |index: usize| {
        runtime
            .chain
            .get(index)
            .is_some_and(|entry| entry.model == model)
    };
    match delay_ms {
        None => {
            let fallback = at.model.checked_add(1)?;
            (attempt == 0 && is_chain_model(fallback)).then_some(Next::Fallback { model: fallback })
        }
        Some(delay_ms) => {
            let is_next_attempt = at.retries.checked_add(1) == Some(attempt);
            let within_retry_bounds =
                attempt <= runtime.retry.max_retries && delay_ms <= runtime.retry.cap_ms;
            (is_next_attempt && within_retry_bounds && is_chain_model(at.model))
                .then_some(Next::Retry { delay_ms })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Gate, after_failure, gate};
    use crate::codec::Provider;
    use crate::history::{History, Message, Piece};
    use crate::journal::Decision;
    use crate::policy::{Next, Position, Reason, StopReason};
    use crate::runtime::{Budgets, ChainEntry, Retry, Runtime};

    const FIRST_MODEL: &str = "m0";
    const SECOND_MODEL: &str = "m1";
    const CAP_MS: u64 = 30_000;
    const MAX_RETRIES: u64 = 3;
    const BUDGETS_WITHOUT_TOKENS: Budgets = Budgets {
        model_calls: 50,
        steps: 25,
        tool_calls_per_tool: 10,
        tokens: None,
    };
    const BUDGETS_WITH_TOKENS: Budgets = Budgets {
        tokens: Some(1_000),
        ..BUDGETS_WITHOUT_TOKENS
    };

    fn chain_entry(model: &str) -> ChainEntry {
        ChainEntry {
            model: model.to_owned(),
            provider: Provider::OpenAi,
            context_window: 100_000,
            max_output_tokens: 1_000,
            reasoning_effort_none: false,
        }
    }

    fn runtime() -> Runtime {
        Runtime {
            budgets: BUDGETS_WITHOUT_TOKENS,
            chain: vec![chain_entry(FIRST_MODEL), chain_entry(SECOND_MODEL)],
            retry: Retry {
                base_ms: 500,
                cap_ms: CAP_MS,
                max_retries: MAX_RETRIES,
            },
            trim_margin_pct: 10,
        }
    }

    fn at(model: usize, retries: u64) -> Position {
        Position { model, retries }
    }

    fn called(attempt: u64, delay_ms: Option<u64>, model: &str) -> Decision {
        Decision::ModelCalled {
            attempt: Some(attempt),
            delay_ms,
            model: Some(model.to_owned()),
        }
    }

    fn one_droppable_group() -> History {
        let mut history = History::default();
        history.push(Message::user("hi".to_owned(), 0));
        history.push(Message::assistant(vec![Piece::Text("a".to_owned())], 2));
        history.push(Message::assistant(vec![Piece::Text("b".to_owned())], 4));
        history
    }

    #[test]
    fn retry_is_adopted_only_for_the_next_attempt_within_bounds() {
        let cases = [
            (
                "next attempt",
                at(0, 1),
                called(2, Some(250), FIRST_MODEL),
                Some(Next::Retry { delay_ms: 250 }),
            ),
            (
                "last allowed attempt",
                at(0, MAX_RETRIES - 1),
                called(MAX_RETRIES, Some(250), FIRST_MODEL),
                Some(Next::Retry { delay_ms: 250 }),
            ),
            (
                "attempt skipped",
                at(0, 1),
                called(3, Some(250), FIRST_MODEL),
                None,
            ),
            (
                "attempt past max_retries",
                at(0, MAX_RETRIES),
                called(MAX_RETRIES + 1, Some(250), FIRST_MODEL),
                None,
            ),
            (
                "another chain model",
                at(0, 1),
                called(2, Some(250), SECOND_MODEL),
                None,
            ),
            (
                "delay at cap_ms",
                at(0, 1),
                called(2, Some(CAP_MS), FIRST_MODEL),
                Some(Next::Retry { delay_ms: CAP_MS }),
            ),
            (
                "delay past cap_ms",
                at(0, 1),
                called(2, Some(CAP_MS + 1), FIRST_MODEL),
                None,
            ),
            ("delay absent", at(0, 1), called(2, None, FIRST_MODEL), None),
        ];

        for (case, position, recorded, next) in cases {
            assert_eq!(
                after_failure(&[recorded], position, &runtime()),
                next,
                "{case}"
            );
        }
    }

    #[test]
    fn fallback_is_adopted_only_to_the_next_chain_model_without_delay() {
        let cases = [
            (
                "next chain model",
                at(0, 2),
                called(0, None, SECOND_MODEL),
                Some(Next::Fallback { model: 1 }),
            ),
            (
                "past the chain end",
                at(1, 2),
                called(0, None, SECOND_MODEL),
                None,
            ),
            (
                "not the next chain model",
                at(0, 2),
                called(0, None, FIRST_MODEL),
                None,
            ),
            (
                "with a delay",
                at(0, 2),
                called(0, Some(250), SECOND_MODEL),
                None,
            ),
            ("attempt 1", at(0, 2), called(1, None, SECOND_MODEL), None),
        ];

        for (case, position, recorded, next) in cases {
            assert_eq!(
                after_failure(&[recorded], position, &runtime()),
                next,
                "{case}"
            );
        }
    }

    #[test]
    fn suspension_and_call_after_a_recorded_trim_are_adopted() {
        let trimmed = Decision::HistoryTrimmed {
            dropped: 0,
            from_seq: None,
            to_seq: None,
        };

        assert_eq!(
            after_failure(
                &[Decision::Suspended(Reason::Refused)],
                at(0, 1),
                &runtime()
            ),
            Some(Next::Suspend(Reason::Refused))
        );
        assert_eq!(
            after_failure(
                &[trimmed, called(2, Some(250), FIRST_MODEL)],
                at(0, 1),
                &runtime()
            ),
            Some(Next::Retry { delay_ms: 250 })
        );
        assert_eq!(after_failure(&[], at(0, 1), &runtime()), None);
    }

    #[test]
    fn gate_adopts_budget_and_context_stops_the_pinned_runtime_can_reach() {
        let stopped = |reason| Some(Decision::Stopped(reason));
        let cases = [
            (
                "steps",
                stopped(StopReason::BudgetSteps),
                BUDGETS_WITHOUT_TOKENS,
                Some(Gate::Stop(StopReason::BudgetSteps)),
            ),
            (
                "model calls",
                stopped(StopReason::BudgetModelCalls),
                BUDGETS_WITHOUT_TOKENS,
                Some(Gate::Stop(StopReason::BudgetModelCalls)),
            ),
            (
                "context too large",
                stopped(StopReason::ContextTooLarge),
                BUDGETS_WITHOUT_TOKENS,
                Some(Gate::Stop(StopReason::ContextTooLarge)),
            ),
            (
                "tokens without a token budget",
                stopped(StopReason::BudgetTokens),
                BUDGETS_WITHOUT_TOKENS,
                None,
            ),
            (
                "tokens with a token budget",
                stopped(StopReason::BudgetTokens),
                BUDGETS_WITH_TOKENS,
                Some(Gate::Stop(StopReason::BudgetTokens)),
            ),
            (
                "a stop the gate never makes",
                stopped(StopReason::Closed),
                BUDGETS_WITH_TOKENS,
                None,
            ),
            (
                "model called",
                Some(called(0, None, FIRST_MODEL)),
                BUDGETS_WITHOUT_TOKENS,
                Some(Gate::Fits),
            ),
            (
                "whole oldest group trimmed",
                Some(Decision::HistoryTrimmed {
                    dropped: 1,
                    from_seq: Some(2),
                    to_seq: Some(2),
                }),
                BUDGETS_WITHOUT_TOKENS,
                Some(Gate::Trim(1)),
            ),
            (
                "trim of messages the history does not hold",
                Some(Decision::HistoryTrimmed {
                    dropped: 1,
                    from_seq: Some(3),
                    to_seq: Some(3),
                }),
                BUDGETS_WITHOUT_TOKENS,
                None,
            ),
            ("nothing recorded", None, BUDGETS_WITHOUT_TOKENS, None),
        ];

        for (case, recorded, budgets, adopted) in cases {
            assert_eq!(
                gate(recorded.as_ref(), &one_droppable_group(), &budgets),
                adopted,
                "{case}"
            );
        }
    }
}
