from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

RunStatus = Literal["completed", "suspended", "stopped", "running"]


@dataclass(frozen=True)
class Usage:
    input_tokens: int
    output_tokens: int


@dataclass(frozen=True)
class PendingApproval:
    call_id: str
    tool: str
    arguments: Mapping[str, object]


@dataclass(frozen=True)
class ChildApproval:
    run_id: str
    call_id: str


@dataclass(frozen=True)
class ChildRun:
    run_id: str
    effect: int
    agent: str
    mode: str
    status: str
    approvals: tuple[ChildApproval, ...]


@dataclass(frozen=True)
class ProviderFailure:
    status: int | None
    code: str | None
    text: str | None


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: RunStatus
    output: str | None
    reason: str | None
    usage: Usage
    pending_approvals: tuple[PendingApproval, ...]
    journal_version: int
    children: tuple[ChildRun, ...]
    handed_off_to: tuple[str, ...]
    failure: ProviderFailure | None = None
