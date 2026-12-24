import asyncio
import json
import logging
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TypedDict

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import Span, SpanKind, Status, StatusCode, Tracer
from opentelemetry.util.types import AttributeValue

from hawser_agents.core import (
    Effect,
    Event,
    doc_array,
    doc_count,
    doc_object,
    doc_string,
    journaled_agent,
)

LOGGER = logging.getLogger("hawser_agents")
RUN_CANCELLED = "RunCancelled"
RUN_FAILURES = (Exception, asyncio.CancelledError)
TRACER_NAME = "hawser_agents"
INVOKE_AGENT = "invoke_agent"
INVOKE_WORKFLOW = "invoke_workflow"
NAME_ATTRIBUTES: Mapping[str, str] = {
    INVOKE_AGENT: "gen_ai.agent.name",
    INVOKE_WORKFLOW: "hawser_agents.workflow.name",
}
CHAT = "chat"
EXECUTE_TOOL = "execute_tool"
TOOL_ERROR = "tool_error"
TOOL_TIMEOUT = "timeout"
SDK_ERROR = "sdk_error"
MODEL_RETRY = "model_retry"
MODEL_FALLBACK = "model_fallback"
MODEL_CALLED = "model_called"
MODEL_RESPONDED = "model_responded"
MODEL_FAILED = "model_failed"
TOOL_RETURNED = "tool_returned"
HISTORY_TRIMMED = "history_trimmed"
RUN_STOPPED = "run_stopped"
RUN_SUSPENDED = "run_suspended"
RUN_CLOSED = "run_closed"
TOOL_THREAD_RUNNING = "tool_thread_running"
TOOL_TASK_RUNNING = "tool_task_running"
STREAM_CONSUMER_STALLED = "stream_consumer_stalled"
TOOL_DENIED = "tool_denied"
REDACTION_FAILED = "redaction_failed"
CHILD_CONFLICT = "child_conflict"
HANDOFF_LIMIT = "handoff_limit"
STEP_FAILED = "step_failed"
CHILD_RETURNED = "child_returned"
CHILD_SUSPENDED = "child_suspended"
CHILD_CREATED = "child_created"
CHILD_COMPLETED = "completed"
TENANT_ATTRIBUTE = "hawser_agents.tenant"
PERMISSION_RULE_ATTRIBUTE = "hawser_agents.permission.rule"
MCP_SERVER_ATTRIBUTE = "hawser_agents.mcp.server"
MEMORY_NAMESPACE_ATTRIBUTE = "hawser_agents.memory.namespace"
MEMORY_FALLBACK_ATTRIBUTE = "hawser_agents.memory.fallback"
MEMORY_UNAVAILABLE = "memory_unavailable"
STREAM_ATTRIBUTE = "hawser_agents.stream"
WORKFLOW_STEP_ATTRIBUTE = "hawser_agents.workflow.step"
ENCRYPTED_CONTENT = "encrypted_content"
ENCRYPTED_CONTENT_MEMBER = f'"{ENCRYPTED_CONTENT}"'
ENCRYPTED_PLACEHOLDER = "[encrypted]"
BARE_VALUE_FIRST = "\x21"
BARE_VALUE_LAST = "\x7e"
QUOTED_CHARACTERS = frozenset('"=\\')

LogFields = TypedDict(
    "LogFields",
    {
        "run_id": str,
        "tenant": str,
        "child_run_id": str,
        "namespace": str,
        "seq": int,
        "class": str,
        "reason": str,
        "model": str,
        "attempt": int,
        "delay_ms": int,
        "tool": str,
        "step": str,
        "rule": str,
        "pointer": str,
        "server": str,
        "problem": str,
        "exit_code": int,
    },
    total=False,
)
Attributes = dict[str, AttributeValue]


@dataclass(frozen=True)
class LogRecord:
    level: int
    event: str
    fields: LogFields


def _is_bare_value(value: str) -> bool:
    return bool(value) and all(
        BARE_VALUE_FIRST <= character <= BARE_VALUE_LAST
        and character not in QUOTED_CHARACTERS
        for character in value
    )


def _rendered_value(value: object) -> str:
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str) and _is_bare_value(value):
        return value
    return json.dumps(value)


def message_text(record: LogRecord) -> str:
    pairs = "".join(
        f" {key}={_rendered_value(value)}" for key, value in record.fields.items()
    )
    return record.event + pairs


def log_event(record: LogRecord) -> None:
    if not LOGGER.isEnabledFor(record.level):
        return
    LOGGER.log(
        record.level,
        message_text(record),
        extra={"event": record.event, **record.fields},
    )


def run_event_record(
    event: Event, run_id: str, tenant: str, failure_class: str | None
) -> LogRecord | None:
    event_type = doc_string(event.get("type"), "event.type")
    seq = doc_count(event.get("seq"), "event.seq")
    if event_type == MODEL_CALLED and failure_class is not None:
        return _next_attempt_record(event, run_id, tenant, seq, failure_class)
    if event_type == HISTORY_TRIMMED:
        fields: LogFields = {"run_id": run_id, "tenant": tenant, "seq": seq}
        return LogRecord(logging.INFO, event_type, fields)
    if event_type in (RUN_STOPPED, RUN_SUSPENDED):
        return _halt_record(event, event_type, run_id, tenant, seq)
    if event_type == TOOL_DENIED:
        return _denial_record(event, run_id, tenant, seq)
    return None


def failure_class_of(error: BaseException) -> str:
    if isinstance(error, asyncio.CancelledError):
        return RUN_CANCELLED
    return type(error).__name__


def sdk_error_record(error_class: str, run_id: str, tenant: str) -> LogRecord:
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "class": error_class,
    }
    return LogRecord(logging.DEBUG, SDK_ERROR, fields)


def pending_failure_class(event: Event, failure_class: str | None) -> str | None:
    event_type = event.get("type")
    if event_type == MODEL_FAILED:
        return doc_string(event.get("class"), "model_failed.class")
    if event_type == MODEL_CALLED:
        return None
    return failure_class


def pending_failed_pointer(event: Event, failed_pointer: str | None) -> str | None:
    if event.get("type") == REDACTION_FAILED:
        return doc_string(event.get("pointer"), "redaction_failed.pointer")
    return failed_pointer


def redaction_failure_record(
    event: Event, failed_pointer: str, run_id: str, tenant: str
) -> LogRecord | None:
    if event.get("type") != RUN_STOPPED or event.get("reason") != REDACTION_FAILED:
        return None
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "seq": doc_count(event.get("seq"), "run_stopped.seq"),
        "tool": doc_string(event.get("tool"), "run_stopped.tool"),
        "pointer": failed_pointer,
    }
    return LogRecord(logging.WARNING, REDACTION_FAILED, fields)


def handoff_limit_record(event: Event, run_id: str, tenant: str) -> LogRecord | None:
    if event.get("type") != RUN_STOPPED or event.get("reason") != HANDOFF_LIMIT:
        return None
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "seq": doc_count(event.get("seq"), "run_stopped.seq"),
    }
    return LogRecord(logging.INFO, HANDOFF_LIMIT, fields)


def step_failed_record(event: Event, run_id: str, tenant: str) -> LogRecord | None:
    if event.get("type") != RUN_STOPPED or event.get("reason") != STEP_FAILED:
        return None
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "seq": doc_count(event.get("seq"), "run_stopped.seq"),
        "step": doc_string(event.get("step"), "run_stopped.step"),
    }
    return LogRecord(logging.INFO, STEP_FAILED, fields)


def _next_attempt_record(
    event: Event, run_id: str, tenant: str, seq: int, failure_class: str
) -> LogRecord:
    attempt = doc_count(event.get("attempt"), "model_called.attempt")
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "seq": seq,
        "class": failure_class,
        "model": doc_string(event.get("model"), "model_called.model"),
        "attempt": attempt,
    }
    delay_ms = event.get("delay_ms")
    if delay_ms is not None:
        fields["delay_ms"] = doc_count(delay_ms, "model_called.delay_ms")
    event_name = MODEL_RETRY if attempt > 0 else MODEL_FALLBACK
    return LogRecord(logging.INFO, event_name, fields)


def _halt_record(
    event: Event, event_type: str, run_id: str, tenant: str, seq: int
) -> LogRecord:
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "seq": seq,
        "reason": doc_string(event.get("reason"), f"{event_type}.reason"),
    }
    tool = event.get("tool")
    if tool is not None:
        fields["tool"] = doc_string(tool, f"{event_type}.tool")
    return LogRecord(logging.WARNING, event_type, fields)


def _denial_record(event: Event, run_id: str, tenant: str, seq: int) -> LogRecord:
    fields: LogFields = {
        "run_id": run_id,
        "tenant": tenant,
        "seq": seq,
        "tool": doc_string(event.get("tool"), "tool_denied.tool"),
    }
    rule = _denying_rule(event)
    if rule is not None:
        fields["rule"] = rule
    return LogRecord(logging.WARNING, TOOL_DENIED, fields)


def _denying_rule(event: Event) -> str | None:
    rule = event.get("rule")
    return None if rule is None else doc_string(rule, "tool_denied.rule")


def _json_text(value: object) -> str:
    return json.dumps(value, ensure_ascii=False)


def _masked_ciphertext(value: object) -> object:
    if isinstance(value, dict):
        return {
            key: ENCRYPTED_PLACEHOLDER
            if key == ENCRYPTED_CONTENT and isinstance(member, str)
            else _masked_ciphertext(member)
            for key, member in value.items()
        }
    if isinstance(value, list):
        return [_masked_ciphertext(item) for item in value]
    return value


def _without_reasoning_ciphertext(text: str) -> str:
    if ENCRYPTED_CONTENT_MEMBER not in text:
        return text
    return _json_text(_masked_ciphertext(json.loads(text)))


def _capture(span: Span, attribute: str, event: Event, member: str) -> None:
    if member in event:
        span.set_attribute(attribute, _json_text(event[member]))


def _end_failed(span: Span, error_type: str, end_time_ns: int | None = None) -> None:
    span.set_attribute("error.type", error_type)
    span.set_status(Status(StatusCode.ERROR))
    span.end(end_time=end_time_ns)


def _tool_attributes(tool: str, call_id: str) -> Attributes:
    return {
        "gen_ai.operation.name": EXECUTE_TOOL,
        "gen_ai.tool.name": tool,
        "gen_ai.tool.call.id": call_id,
    }


@dataclass(frozen=True)
class AgentTracing:
    tracer: Tracer
    capture_content: bool
    name: str
    operation: str = INVOKE_AGENT

    def start(self, run_id: str, tenant: str) -> "RunTracing":
        return RunTracing(self, run_id, tenant)


class RunTracing:
    def __init__(
        self,
        settings: AgentTracing,
        run_id: str,
        tenant: str,
        parent: Context | None = None,
    ) -> None:
        self._tracer = settings.tracer
        self._capture_content = settings.capture_content
        self._run_id = run_id
        self._tenant = tenant
        self._traces_workflow = settings.operation == INVOKE_WORKFLOW
        attributes: Attributes = {
            "gen_ai.operation.name": settings.operation,
            NAME_ATTRIBUTES[settings.operation]: settings.name,
            "hawser_agents.run_id": run_id,
            TENANT_ATTRIBUTE: tenant,
        }
        self._span = self._tracer.start_span(
            f"{settings.operation} {settings.name}",
            context=parent,
            kind=SpanKind.INTERNAL,
            attributes=attributes,
        )
        self._parent = trace.set_span_in_context(self._span)
        self._model_spans: dict[int, Span] = {}
        self._tool_spans: dict[int, Span] = {}
        self._timed_out: set[int] = set()

    def run_started(self, entry: str) -> None:
        if not self._capture_content or self._traces_workflow:
            return
        agent = journaled_agent(entry)
        self._span.set_attributes(
            {
                "gen_ai.system_instructions": doc_string(
                    agent.get("instructions"), "run_started.agent.instructions"
                ),
                "gen_ai.tool.definitions": _json_text(
                    doc_array(agent.get("tools", []), "run_started.agent.tools")
                ),
            }
        )

    def model_dispatched(self, seq: int, effect: Effect) -> None:
        model = doc_string(effect.get("model"), "model_call.model")
        attributes: Attributes = {
            "gen_ai.operation.name": CHAT,
            "gen_ai.provider.name": doc_string(
                effect.get("provider"), "model_call.provider"
            ),
            "gen_ai.request.model": model,
        }
        if self._capture_content:
            attributes["gen_ai.input.messages"] = _without_reasoning_ciphertext(
                doc_string(effect.get("request"), "model_call.request")
            )
        if doc_object(effect.get("http"), "model_call.http").get("stream") is True:
            attributes[STREAM_ATTRIBUTE] = True
        self._model_spans[seq] = self._child(
            f"{CHAT} {model}", SpanKind.CLIENT, attributes
        )

    def tool_dispatched(
        self,
        seq: int,
        call_id: str,
        tool: str,
        arguments: Mapping[str, object],
        mcp_server: str | None,
        memory_namespace: str | None,
    ) -> None:
        attributes = self._step_attributes(tool, call_id)
        if mcp_server is not None:
            attributes[MCP_SERVER_ATTRIBUTE] = mcp_server
        if memory_namespace is not None:
            attributes[MEMORY_NAMESPACE_ATTRIBUTE] = memory_namespace
        if self._capture_content:
            attributes["gen_ai.tool.call.arguments"] = _json_text(arguments)
        self._tool_spans[seq] = self._child(
            f"{EXECUTE_TOOL} {tool}", SpanKind.INTERNAL, attributes
        )

    def child_dispatched(
        self, seq: int, call_id: str | None, tool: str, step: str | None
    ) -> None:
        attributes: Attributes = {
            "gen_ai.operation.name": EXECUTE_TOOL,
            "gen_ai.tool.name": tool,
        }
        if call_id is not None:
            attributes["gen_ai.tool.call.id"] = call_id
        if step is not None:
            attributes[WORKFLOW_STEP_ATTRIBUTE] = step
        self._tool_spans[seq] = self._child(
            f"{EXECUTE_TOOL} {tool}", SpanKind.INTERNAL, attributes
        )

    def child_run(
        self, seq: int | None, agent_name: str, capture_content: bool, run_id: str
    ) -> "RunTracing":
        dispatched = None if seq is None else self._tool_spans.get(seq)
        parent = self._span if dispatched is None else dispatched
        return RunTracing(
            AgentTracing(self._tracer, capture_content, agent_name, INVOKE_AGENT),
            run_id,
            self._tenant,
            trace.set_span_in_context(parent),
        )

    def child_conflict(self, child_run_id: str) -> None:
        fields: LogFields = {
            "run_id": self._run_id,
            "tenant": self._tenant,
            "child_run_id": child_run_id,
        }
        log_event(LogRecord(logging.WARNING, CHILD_CONFLICT, fields))

    def tool_timed_out(self, seq: int) -> None:
        self._timed_out.add(seq)

    def memory_searched(self, seq: int, fallback: bool) -> None:
        span = self._tool_spans.get(seq)
        if span is not None:
            span.set_attribute(MEMORY_FALLBACK_ATTRIBUTE, fallback)

    def memory_unavailable(self, namespace: str, cause_class: str) -> None:
        fields: LogFields = {
            "run_id": self._run_id,
            "tenant": self._tenant,
            "namespace": namespace,
            "class": cause_class,
        }
        log_event(LogRecord(logging.WARNING, MEMORY_UNAVAILABLE, fields))

    def observe(self, events: Sequence[Event]) -> None:
        failure_class: str | None = None
        failed_pointer: str | None = None
        for event in events:
            self._end_effect_span(event)
            if event.get("type") == TOOL_DENIED:
                self._record_denial(event)
            record = run_event_record(event, self._run_id, self._tenant, failure_class)
            if record is not None:
                log_event(record)
            if failed_pointer is not None:
                redaction = redaction_failure_record(
                    event, failed_pointer, self._run_id, self._tenant
                )
                if redaction is not None:
                    log_event(redaction)
            for stop in (
                handoff_limit_record(event, self._run_id, self._tenant),
                step_failed_record(event, self._run_id, self._tenant),
            ):
                if stop is not None:
                    log_event(stop)
            failure_class = pending_failure_class(event, failure_class)
            failed_pointer = pending_failed_pointer(event, failed_pointer)

    def run_closed(self) -> None:
        fields: LogFields = {"run_id": self._run_id, "tenant": self._tenant}
        log_event(LogRecord(logging.INFO, RUN_CLOSED, fields))

    def tool_thread_running(self, tool: str) -> None:
        fields: LogFields = {
            "run_id": self._run_id,
            "tenant": self._tenant,
            "tool": tool,
        }
        log_event(LogRecord(logging.WARNING, TOOL_THREAD_RUNNING, fields))

    def tool_task_running(self, tool: str) -> None:
        fields: LogFields = {
            "run_id": self._run_id,
            "tenant": self._tenant,
            "tool": tool,
        }
        log_event(LogRecord(logging.WARNING, TOOL_TASK_RUNNING, fields))

    def stream_consumer_stalled(self, model: str) -> None:
        fields: LogFields = {
            "run_id": self._run_id,
            "tenant": self._tenant,
            "model": model,
        }
        log_event(LogRecord(logging.WARNING, STREAM_CONSUMER_STALLED, fields))

    def failed(self, error: BaseException) -> None:
        error_class = failure_class_of(error)
        self._span.set_attribute("error.type", error_class)
        self._span.set_status(Status(StatusCode.ERROR))
        log_event(sdk_error_record(error_class, self._run_id, self._tenant))

    def end(self) -> None:
        for span in (*self._model_spans.values(), *self._tool_spans.values()):
            span.end()
        self._model_spans.clear()
        self._tool_spans.clear()
        self._span.end()

    def _child(
        self,
        name: str,
        kind: SpanKind,
        attributes: Attributes,
        start_time_ns: int | None = None,
    ) -> Span:
        return self._tracer.start_span(
            name,
            context=self._parent,
            kind=kind,
            attributes={**attributes, TENANT_ATTRIBUTE: self._tenant},
            start_time=start_time_ns,
        )

    def _step_attributes(self, tool: str, call_id: str) -> Attributes:
        attributes = _tool_attributes(tool, call_id)
        if self._traces_workflow:
            attributes[WORKFLOW_STEP_ATTRIBUTE] = call_id
        return attributes

    def _record_denial(self, event: Event) -> None:
        tool = doc_string(event.get("tool"), "tool_denied.tool")
        call_id = doc_string(event.get("call_id"), "tool_denied.call_id")
        attributes = self._step_attributes(tool, call_id)
        rule = _denying_rule(event)
        if rule is not None:
            attributes[PERMISSION_RULE_ATTRIBUTE] = rule
        denied_at_ns = time.time_ns()
        span = self._child(
            f"{EXECUTE_TOOL} {tool}", SpanKind.INTERNAL, attributes, denied_at_ns
        )
        _end_failed(span, TOOL_DENIED, denied_at_ns)

    def _end_effect_span(self, event: Event) -> None:
        event_type = event.get("type")
        if event_type == MODEL_RESPONDED:
            self._end_model_span(event, None)
        elif event_type == MODEL_FAILED:
            failure = doc_string(event.get("class"), "model_failed.class")
            self._end_model_span(event, failure)
        elif event_type == TOOL_RETURNED:
            self._end_tool_span(event)
        elif event_type in (CHILD_RETURNED, CHILD_SUSPENDED, CHILD_CREATED):
            self._end_child_span(event)

    def _end_model_span(self, event: Event, failure_class: str | None) -> None:
        seq = doc_count(event.get("effect"), f"{event.get('type')}.effect")
        span = self._model_spans.pop(seq, None)
        if span is None:
            return
        usage = event.get("usage")
        if usage is not None:
            tokens = doc_object(usage, "event.usage")
            span.set_attribute(
                "gen_ai.usage.input_tokens",
                doc_count(tokens.get("input_tokens"), "event.usage.input_tokens"),
            )
            span.set_attribute(
                "gen_ai.usage.output_tokens",
                doc_count(tokens.get("output_tokens"), "event.usage.output_tokens"),
            )
        if failure_class is not None:
            _end_failed(span, failure_class)
            return
        if "content" in event:
            span.set_attribute(
                "gen_ai.output.messages",
                _without_reasoning_ciphertext(_json_text(event["content"])),
            )
        span.end()

    def _end_child_span(self, event: Event) -> None:
        seq = doc_count(event.get("effect"), f"{event.get('type')}.effect")
        span = self._tool_spans.pop(seq, None)
        if span is None:
            return
        status = event.get("status")
        if event.get("type") == CHILD_RETURNED and status != CHILD_COMPLETED:
            code = event.get("code")
            _end_failed(span, doc_string(code, "child_returned.code"))
            return
        span.end()

    def _end_tool_span(self, event: Event) -> None:
        seq = doc_count(event.get("effect"), "tool_returned.effect")
        span = self._tool_spans.pop(seq, None)
        timed_out = seq in self._timed_out
        self._timed_out.discard(seq)
        if span is None:
            return
        _capture(span, "gen_ai.tool.call.result", event, "output")
        if timed_out:
            _end_failed(span, TOOL_TIMEOUT)
        elif event.get("error") is True:
            _end_failed(span, TOOL_ERROR)
        else:
            span.end()
