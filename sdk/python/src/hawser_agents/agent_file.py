import os
from collections.abc import Sequence
from pathlib import Path

from hawser_agents.core import (
    AGENT_CYCLE,
    INVALID_INPUT,
    INVALID_WORKFLOW,
    CoreRejected,
    call_json,
    doc_object,
)
from hawser_agents.errors import AgentFileError, CoreDefect

FILE_MAX_BYTES = 1024 * 1024
FORMAT_BY_SUFFIX = {".json": "json", ".yaml": "yaml", ".yml": "yaml"}
FILE_REJECTIONS = frozenset({INVALID_INPUT, AGENT_CYCLE, INVALID_WORKFLOW})


def load_agent_file(
    path: str | os.PathLike[str],
    tools: Sequence[str],
    mcp_servers: Sequence[str],
    memories: Sequence[str],
) -> dict[str, object]:
    shown = os.fspath(path)
    format = FORMAT_BY_SUFFIX.get(Path(shown).suffix)
    if format is None:
        raise AgentFileError(shown, "must end in .json, .yaml or .yml")
    text = _read_text(shown)
    try:
        loaded = call_json(
            {
                "type": "load_agent_file",
                "format": format,
                "text": text,
                "tools": list(tools),
                "mcp_servers": list(mcp_servers),
                "memories": list(memories),
            }
        )
    except CoreRejected as rejected:
        if rejected.kind not in FILE_REJECTIONS:
            raise CoreDefect(f"core rejected an agent file load: {rejected}") from None
        raise AgentFileError(shown, rejected.message) from None
    return doc_object(loaded.get("agent_file"), "doc.ok.agent_file")


def _read_text(path: str) -> str:
    try:
        with open(path, "rb") as file:
            content = file.read(FILE_MAX_BYTES + 1)
    except OSError as error:
        raise AgentFileError(path, "cannot be read") from error
    if len(content) > FILE_MAX_BYTES:
        raise AgentFileError(path, "larger than 1 MiB")
    try:
        return content.decode("utf-8")
    except UnicodeDecodeError:
        raise AgentFileError(path, "must be UTF-8 text") from None
