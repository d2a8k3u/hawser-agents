import inspect
import types
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, Union, get_args, get_origin, get_type_hints, overload

ToolFunction = Callable[..., object]

NULL = "null"
SCALAR_TYPES: Mapping[object, str] = {
    str: "string",
    int: "integer",
    float: "number",
    bool: "boolean",
    type(None): NULL,
}
LITERAL_VALUE_TYPES: Mapping[type, str] = {
    str: "string",
    int: "integer",
    bool: "boolean",
    type(None): NULL,
}
SUPPORTED_PARAMETER_KINDS = (
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
    inspect.Parameter.KEYWORD_ONLY,
)
UNION_ORIGINS = (Union, types.UnionType)


@dataclass(frozen=True)
class ToolContext:
    run_id: str
    idempotency_key: str


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    parameters: Mapping[str, object]
    requires_approval: bool
    fn: ToolFunction
    context_parameter: str | None
    redact: tuple[str, ...] = ()
    at_most_once: bool = False

    def invoke(self, arguments: Mapping[str, object], context: ToolContext) -> object:
        if self.context_parameter is None:
            return self.fn(**arguments)
        return self.fn(**arguments, **{self.context_parameter: context})


@overload
def tool(fn: ToolFunction, /) -> Tool: ...
@overload
def tool(
    *,
    name: str | None = None,
    requires_approval: bool = False,
    redact: Sequence[str] = (),
    description: str | None = None,
    at_most_once: bool = False,
) -> Callable[[ToolFunction], Tool]: ...
def tool(
    fn: ToolFunction | None = None,
    /,
    *,
    name: str | None = None,
    requires_approval: bool = False,
    redact: Sequence[str] = (),
    description: str | None = None,
    at_most_once: bool = False,
) -> Tool | Callable[[ToolFunction], Tool]:
    if name is not None and not isinstance(name, str):
        raise TypeError("name must be a str")
    if isinstance(redact, str):
        raise TypeError("redact must be a sequence of JSON Pointers, not a str")
    if description is not None and not isinstance(description, str):
        raise TypeError("description must be a str")
    if not isinstance(at_most_once, bool):
        raise TypeError("at_most_once must be a bool")

    def declare(function: ToolFunction) -> Tool:
        parameters, context_parameter = derive_schema(function)
        return Tool(
            name=function.__name__ if name is None else name,
            description=_description(function) if description is None else description,
            parameters=parameters,
            requires_approval=requires_approval,
            fn=function,
            context_parameter=context_parameter,
            redact=tuple(redact),
            at_most_once=at_most_once,
        )

    return declare if fn is None else declare(fn)


class _UnsupportedHint(Exception):
    pass


def derive_schema(fn: ToolFunction) -> tuple[dict[str, object], str | None]:
    hints: dict[str, object] = get_type_hints(fn)
    properties: dict[str, object] = {}
    required: list[str] = []
    context_parameter: str | None = None
    for name, parameter in inspect.signature(fn).parameters.items():
        try:
            hint = _parameter_hint(parameter, hints)
            if hint is ToolContext:
                if context_parameter is not None:
                    raise _UnsupportedHint("only one ToolContext parameter is allowed")
                context_parameter = name
                continue
            properties[name] = _hint_schema(hint)
        except _UnsupportedHint as problem:
            raise TypeError(f"{fn.__name__}: parameter {name!r}: {problem}") from None
        if parameter.default is inspect.Parameter.empty:
            required.append(name)
    schema: dict[str, object] = {"type": "object", "properties": properties}
    if required:
        schema["required"] = required
    schema["additionalProperties"] = False
    return schema, context_parameter


def _parameter_hint(
    parameter: inspect.Parameter, hints: Mapping[str, object]
) -> object:
    if parameter.kind not in SUPPORTED_PARAMETER_KINDS:
        raise _UnsupportedHint(
            f"{parameter.kind.description} parameters are not supported"
        )
    if parameter.name not in hints:
        raise _UnsupportedHint("type annotation required")
    return hints[parameter.name]


def _hint_schema(hint: object) -> dict[str, object]:
    if hint in SCALAR_TYPES:
        return {"type": SCALAR_TYPES[hint]}
    origin = get_origin(hint)
    args = get_args(hint)
    if origin is list and len(args) == 1:
        return {"type": "array", "items": _hint_schema(args[0])}
    if origin is dict and len(args) == 2:
        if args[0] is not str:
            raise _UnsupportedHint(f"dict keys must be str, not {args[0]!r}")
        return {"type": "object", "additionalProperties": _hint_schema(args[1])}
    if origin is Literal:
        return _literal_schema(args)
    if origin in UNION_ORIGINS:
        present = [arg for arg in args if arg is not type(None)]
        if len(present) == 1 and len(args) == 2:
            return _nullable(_hint_schema(present[0]))
    raise _UnsupportedHint(f"unsupported annotation {hint!r}")


def _literal_schema(values: tuple[object, ...]) -> dict[str, object]:
    json_types: list[str] = []
    for value in values:
        json_type = LITERAL_VALUE_TYPES.get(type(value))
        if json_type is None:
            raise _UnsupportedHint(f"unsupported Literal value {value!r}")
        if json_type not in json_types:
            json_types.append(json_type)
    return {"type": _type_keyword(json_types), "enum": list(values)}


def _nullable(schema: dict[str, object]) -> dict[str, object]:
    declared = schema["type"]
    json_types = list(declared) if isinstance(declared, list) else [declared]
    if NULL in json_types:
        return schema
    nullable = {**schema, "type": [*json_types, NULL]}
    enum = schema.get("enum")
    if isinstance(enum, list):
        nullable["enum"] = [*enum, None]
    return nullable


def _type_keyword(json_types: list[str]) -> str | list[str]:
    return json_types[0] if len(json_types) == 1 else json_types


def _description(fn: ToolFunction) -> str:
    lines: list[str] = []
    for line in (inspect.getdoc(fn) or "").splitlines():
        if not line.strip():
            if lines:
                break
            continue
        lines.append(line.strip())
    return " ".join(lines)
