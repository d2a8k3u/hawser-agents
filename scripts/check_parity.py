import argparse
import dataclasses
import inspect
import json
import re
import subprocess
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path

import hawser_agents

REPO_ROOT = Path(__file__).resolve().parents[1]
TS_SDK = REPO_ROOT / "sdk" / "typescript"
TS_SOURCE = TS_SDK / "src"
TS_ENTRY = TS_SDK / "dist" / "index.js"
DEFAULT_EXCEPTIONS = Path(__file__).resolve().parent / "parity-exceptions.txt"

EXCEPTION_FIELDS = 3
NO_COUNTERPART = "-"
NODE_TIMEOUT_S = 60
EXIT_DIFFERENCES = 1
EXIT_UNAVAILABLE = 2

EXPORTS = "exports"
AGENT_METHODS = "Agent methods"
TS_CONSTRUCTOR = "constructor"
TS_OPTION_SHAPES: Mapping[str, tuple[str, str]] = {
    "Agent": ("agent.ts", "AgentOptions"),
    "Workflow": ("workflow.ts", "WorkflowOptions"),
    "Budgets": ("agent.ts", "Budgets"),
    "Retry": ("agent.ts", "Retry"),
    "ModelSettings": ("agent.ts", "ModelSettings"),
    "ProviderConfig": ("providers.ts", "ProviderConfig"),
    "McpHttp": ("mcp.ts", "McpHttpOptions"),
    "McpStdio": ("mcp.ts", "McpStdioOptions"),
    "McpToolSettings": ("mcp.ts", "McpToolSettings"),
    "Permissions": ("agent.ts", "Permissions"),
    "Rule": ("agent.ts", "Rule"),
    "JournalEncryption": ("stores/store.ts", "JournalEncryption"),
}
PY_DATACLASS_SHAPES: Mapping[str, type] = {
    "Budgets": hawser_agents.Budgets,
    "Retry": hawser_agents.Retry,
    "ModelSettings": hawser_agents.ModelSettings,
    "ProviderConfig": hawser_agents.ProviderConfig,
    "McpHttp": hawser_agents.McpHttp,
    "McpStdio": hawser_agents.McpStdio,
    "McpToolSettings": hawser_agents.McpToolSettings,
    "Permissions": hawser_agents.Permissions,
    "Rule": hawser_agents.Rule,
    "JournalEncryption": hawser_agents.JournalEncryption,
}

TS_TYPE_EXPORT = re.compile(r"^export type \{([^}]*)\} from ", re.MULTILINE)
TS_PROPERTY = re.compile(r"(?:^|;)\s*(?:readonly\s+)?(\w+)\??\s*:")
TS_RUNTIME_SURFACE = """
const surface = await import(process.argv[1]);
const methods = new Set();
for (let shape = surface.Agent.prototype; shape !== Object.prototype; shape = Object.getPrototypeOf(shape)) {
  Object.getOwnPropertyNames(shape).forEach((name) => methods.add(name));
}
const functionOwnNames = new Set(Object.getOwnPropertyNames(function () {}));
for (let shape = surface.Agent; shape !== Function.prototype; shape = Object.getPrototypeOf(shape)) {
  Object.getOwnPropertyNames(shape)
    .filter((name) => !functionOwnNames.has(name))
    .forEach((name) => methods.add(name));
}
console.log(JSON.stringify({
  exports: Object.keys(surface),
  methods: [...methods],
}));
"""

Surface = Mapping[str, frozenset[str]]
Renames = Mapping[str, str | None]


@dataclasses.dataclass(frozen=True)
class Exceptions:
    renames: Renames = dataclasses.field(default_factory=dict)
    typescript_only: frozenset[str] = frozenset()


class SurfaceUnavailable(Exception):
    pass


def snake_to_camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(word[:1].upper() + word[1:] for word in rest)


def parse_exceptions(text: str) -> Exceptions:
    renames: dict[str, str | None] = {}
    typescript_only: set[str] = set()
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        fields = [field.strip() for field in line.split("|")]
        if len(fields) != EXCEPTION_FIELDS or not all(fields):
            raise ValueError(
                f"line {number}: expected 'py_name or - | ts_name or - | reason',"
                f" got {line!r}"
            )
        py_name, ts_name, _reason = fields
        if py_name == NO_COUNTERPART and ts_name == NO_COUNTERPART:
            raise ValueError(f"line {number}: names neither a py nor a ts name")
        if py_name == NO_COUNTERPART:
            if ts_name in typescript_only:
                raise ValueError(f"line {number}: duplicate exception for {ts_name}")
            typescript_only.add(ts_name)
            continue
        if py_name in renames:
            raise ValueError(f"line {number}: duplicate exception for {py_name}")
        renames[py_name] = None if ts_name == NO_COUNTERPART else ts_name
    return Exceptions(renames=renames, typescript_only=frozenset(typescript_only))


def diff_surfaces(py: Surface, ts: Surface, exceptions: Exceptions) -> list[str]:
    renames = exceptions.renames
    problems: list[str] = []
    applied: set[str] = set()
    applied_typescript_only: set[str] = set()
    for category in sorted(py.keys() | ts.keys()):
        ts_names = ts.get(category, frozenset())
        unmatched_ts = set(ts_names)
        for py_name in sorted(py.get(category, frozenset())):
            if py_name in renames and _exception_applies(
                py_name, renames[py_name], ts_names
            ):
                applied.add(py_name)
                unmatched_ts.discard(renames[py_name])
                continue
            expected = snake_to_camel(py_name)
            if expected in unmatched_ts:
                unmatched_ts.remove(expected)
            else:
                problems.append(f"{category}: {py_name} has no TypeScript counterpart")
        excused = unmatched_ts & exceptions.typescript_only
        applied_typescript_only |= excused
        problems.extend(
            f"{category}: {ts_name} has no Python counterpart"
            for ts_name in sorted(unmatched_ts - excused)
        )
    problems.extend(
        f"stale exception: {py_name}" for py_name in sorted(renames.keys() - applied)
    )
    problems.extend(
        f"stale exception: {NO_COUNTERPART} | {ts_name}"
        for ts_name in sorted(exceptions.typescript_only - applied_typescript_only)
    )
    return problems


def _exception_applies(
    py_name: str, ts_name: str | None, ts_names: frozenset[str]
) -> bool:
    if ts_name is None:
        return snake_to_camel(py_name) not in ts_names
    return ts_name in ts_names


def _options(shape_name: str) -> str:
    return f"{shape_name} options"


def _field_names(fields: Iterable[dataclasses.Field[object]]) -> frozenset[str]:
    return frozenset(field.name for field in fields)


def python_surface() -> dict[str, frozenset[str]]:
    agent = hawser_agents.Agent
    return {
        EXPORTS: frozenset(hawser_agents.__all__),
        AGENT_METHODS: frozenset(
            name
            for name, member in inspect.getmembers(agent, callable)
            if not name.startswith("_")
        ),
        _options("Agent"): frozenset(inspect.signature(agent).parameters),
        _options("Workflow"): frozenset(
            inspect.signature(hawser_agents.Workflow).parameters
        ),
        **{
            _options(shape_name): _field_names(dataclasses.fields(shape))
            for shape_name, shape in PY_DATACLASS_SHAPES.items()
        },
    }


def typescript_surface() -> dict[str, frozenset[str]]:
    runtime = _typescript_runtime_surface()
    type_exports = TS_TYPE_EXPORT.findall((TS_SOURCE / "index.ts").read_text())
    surface = {
        EXPORTS: frozenset(runtime["exports"])
        | frozenset(
            name.strip() for names in type_exports for name in names.split(",")
        ),
        AGENT_METHODS: frozenset(runtime["methods"]) - {TS_CONSTRUCTOR},
    }
    for shape_name, (source, type_name) in TS_OPTION_SHAPES.items():
        surface[_options(shape_name)] = typescript_properties(
            (TS_SOURCE / source).read_text(), type_name
        )
    return surface


def _typescript_runtime_surface() -> dict[str, list[str]]:
    if not TS_ENTRY.is_file():
        raise SurfaceUnavailable(
            f"{TS_ENTRY} is missing; run npm run build:native && npm run build"
            " in sdk/typescript"
        )
    completed = subprocess.run(
        ["node", "--input-type=module", "-e", TS_RUNTIME_SURFACE, TS_ENTRY.as_uri()],
        capture_output=True,
        text=True,
        timeout=NODE_TIMEOUT_S,
        check=False,
    )
    if completed.returncode != 0:
        raise SurfaceUnavailable(
            f"importing {TS_ENTRY} failed: {completed.stderr.strip()}"
        )
    decoded: object = json.loads(completed.stdout)
    if not isinstance(decoded, dict):
        raise SurfaceUnavailable(f"unexpected surface from node: {completed.stdout!r}")
    return {key: _string_list(decoded.get(key), key) for key in ("exports", "methods")}


def _string_list(value: object, key: str) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise SurfaceUnavailable(f"node surface {key!r} is not a list of names")
    return list(value)


def typescript_properties(source_text: str, type_name: str) -> frozenset[str]:
    block = re.search(
        rf"^export type {re.escape(type_name)} = \{{(.*?)\}};",
        source_text,
        re.DOTALL | re.MULTILINE,
    )
    if block is None:
        raise SurfaceUnavailable(f"export type {type_name} not found")
    return frozenset(TS_PROPERTY.findall(block.group(1)))


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="check_parity.py")
    parser.add_argument("--exceptions", type=Path, default=DEFAULT_EXCEPTIONS)
    exceptions_path: Path = parser.parse_args(argv).exceptions
    try:
        renames = parse_exceptions(exceptions_path.read_text())
        problems = diff_surfaces(python_surface(), typescript_surface(), renames)
    except (OSError, ValueError, SurfaceUnavailable) as unavailable:
        print(unavailable, file=sys.stderr)
        return EXIT_UNAVAILABLE
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        return EXIT_DIFFERENCES
    print("parity ok")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
