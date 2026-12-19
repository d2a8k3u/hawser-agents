from collections.abc import Callable, Mapping, Sequence
from functools import partial

from hawser_agents.core import Doc, Effect, doc_string
from hawser_agents.providers import Providers
from hawser_agents.run.inputs import Completion, CoreInput
from hawser_agents.stream import (
    ReadPause,
    SseEvent,
    StreamBuffer,
    StreamPacer,
    doc_stream_events,
)
from hawser_agents.tracing import RunTracing

Submit = Callable[[CoreInput], Doc]


async def call_model(
    seq: int,
    effect: Effect,
    providers: Providers,
    model_timeouts_s: Mapping[str, float],
    tracing: RunTracing,
    stream: StreamBuffer | None,
    submit: Submit,
) -> Completion:
    model = doc_string(effect.get("model"), "model_call.model")
    provider = doc_string(effect.get("provider"), "model_call.provider")
    timeout_s = model_timeouts_s.get(model)
    if timeout_s is None:
        timeout_s = providers.config(provider).timeout_s
    on_stream = None
    if stream is not None:
        pacer = StreamPacer(
            stream,
            budget_s=timeout_s,
            on_spent=partial(tracing.stream_consumer_stalled, model),
        )
        on_stream = partial(_stream_batch, submit, seq, pacer)
    outcome = await providers.call(effect, timeout_s, on_stream)
    return {"type": "model_result", "effect": seq, **outcome}


async def _stream_batch(
    submit: Submit,
    seq: int,
    pacer: StreamPacer,
    batch: Sequence[SseEvent],
    pause: ReadPause,
) -> None:
    doc = submit(
        {
            "type": "model_stream",
            "effect": seq,
            "events": [{"event": event.event, "data": event.data} for event in batch],
        }
    )
    for stream_event in doc_stream_events(doc.delta, doc.events):
        await pacer.emit(stream_event, pause)
