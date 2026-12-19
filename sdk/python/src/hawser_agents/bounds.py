import math


def bounded_seconds(seconds: float, field: str) -> float:
    if not (math.isfinite(seconds) and seconds > 0):
        raise ValueError(f"{field} must be a positive finite number of seconds")
    return seconds


def at_least_one_in_flight(max_in_flight: int) -> int:
    if max_in_flight < 1:
        raise ValueError("max_in_flight must be at least 1")
    return max_in_flight
