from typing import Literal

MAX_CALL_ATTEMPTS = 3
RETRY_BACKOFF_BASE_S = 0.5
RETRY_BACKOFF_FACTOR = 2.0
HEADER_MISMATCH_RETRY_ATTEMPT = 1
HEADER_MISMATCH_DELAY_S = 0.0

RetryReason = Literal["unsent", "unavailable", "header_mismatch"]


def retry_delay_s(attempt: int, reason: RetryReason, idempotent: bool) -> float | None:
    if attempt >= MAX_CALL_ATTEMPTS:
        return None
    if reason == "header_mismatch":
        if attempt == HEADER_MISMATCH_RETRY_ATTEMPT:
            return HEADER_MISMATCH_DELAY_S
        return None
    if reason == "unavailable" and not idempotent:
        return None
    return RETRY_BACKOFF_BASE_S * RETRY_BACKOFF_FACTOR ** (attempt - 1)


def retry_delay_within_s(
    attempt: int, reason: RetryReason, idempotent: bool, remaining_s: float
) -> float | None:
    delay_s = retry_delay_s(attempt, reason, idempotent)
    if delay_s is None or delay_s >= remaining_s:
        return None
    return delay_s
