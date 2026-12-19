import json
from collections.abc import Iterable

from hawser_agents.core import doc_array, doc_count, doc_object, doc_string

MODEL_RESPONDED = "model_responded"
CHILD_STARTED = "child_started"
TOOL_CALL_BLOCK = "tool_call"


class ChildCalls:
    def __init__(self, entries: Iterable[str]) -> None:
        self._tool_by_call_id: dict[str, str] = {}
        self._call_id_by_child_effect: dict[int, str] = {}
        self.record(entries)

    def record(self, entries: Iterable[str]) -> None:
        for entry in entries:
            if MODEL_RESPONDED in entry or CHILD_STARTED in entry:
                self._record_entry(doc_object(json.loads(entry), "journal.entry"))

    def tool_of_call(self, call_id: str | None, agent: str) -> str:
        if call_id is None:
            return agent
        return self._tool_by_call_id.get(call_id, agent)

    def tool_of_child(self, child_effect: int, agent: str) -> str:
        return self.tool_of_call(self._call_id_by_child_effect.get(child_effect), agent)

    def _record_entry(self, entry: dict[str, object]) -> None:
        entry_type = entry.get("type")
        if entry_type == MODEL_RESPONDED:
            response = doc_object(entry.get("response"), "model_responded.response")
            for block in doc_array(
                response.get("content", []), "model_responded.response.content"
            ):
                fields = doc_object(block, "model_responded.response.content[]")
                if fields.get("type") == TOOL_CALL_BLOCK:
                    self._tool_by_call_id[
                        doc_string(fields.get("id"), "model_responded.content[].id")
                    ] = doc_string(fields.get("name"), "model_responded.content[].name")
        elif entry_type == CHILD_STARTED and "call_id" in entry:
            effect = doc_count(entry.get("effect"), "child_started.effect")
            self._call_id_by_child_effect[effect] = doc_string(
                entry.get("call_id"), "child_started.call_id"
            )
