import pytest
from check_parity import (
    Exceptions,
    diff_surfaces,
    parse_exceptions,
    python_surface,
    snake_to_camel,
    typescript_properties,
)


def test_snake_to_camel() -> None:
    assert snake_to_camel("trim_margin_pct") == "trimMarginPct"
    assert snake_to_camel("tool_timeout_s") == "toolTimeoutS"
    assert snake_to_camel("SQLiteStore") == "SQLiteStore"


def test_exceptions_parse_rejects_missing_reason() -> None:
    with pytest.raises(ValueError, match="line 2"):
        parse_exceptions(
            "SQLiteStore | SqliteStore | TS class naming\nsync_tool_threads | - |\n"
        )


def test_exceptions_parse_maps_dash_to_absent_counterpart() -> None:
    renames = parse_exceptions(
        "SQLiteStore | SqliteStore | TS class naming\n\nconnect_timeout_s | - | no connect timeout\n"
    )

    assert renames == Exceptions(
        renames={"SQLiteStore": "SqliteStore", "connect_timeout_s": None}
    )


def test_exceptions_parse_keeps_typescript_only_names() -> None:
    exceptions = parse_exceptions(
        "- | RunCancelled | py uses asyncio cancellation (CancelledError)\n"
    )

    assert exceptions == Exceptions(typescript_only=frozenset({"RunCancelled"}))


def test_exceptions_parse_rejects_row_without_any_name() -> None:
    with pytest.raises(ValueError, match="line 1"):
        parse_exceptions("- | - | nothing on either side\n")


def test_exceptions_parse_rejects_duplicate_typescript_only_name() -> None:
    with pytest.raises(ValueError, match="line 2"):
        parse_exceptions("- | RunCancelled | one\n- | RunCancelled | two\n")


def test_diff_accepts_typescript_only_exception() -> None:
    py = {"exports": frozenset({"Agent"})}
    ts = {"exports": frozenset({"Agent", "RunCancelled"})}

    assert (
        diff_surfaces(py, ts, Exceptions(typescript_only=frozenset({"RunCancelled"})))
        == []
    )


def test_diff_reports_typescript_only_exception_made_stale_by_python_name() -> None:
    py = {"exports": frozenset({"Agent", "RunCancelled"})}
    ts = {"exports": frozenset({"Agent", "RunCancelled"})}

    assert diff_surfaces(
        py, ts, Exceptions(typescript_only=frozenset({"RunCancelled"}))
    ) == ["stale exception: - | RunCancelled"]


def test_missing_typescript_field_in_mcp_shape_is_reported() -> None:
    shape = "McpToolSettings options"
    typescript = (
        "export type McpToolSettings = { readonly requiresApproval?: boolean };"
    )
    py = {shape: python_surface()[shape]}
    ts = {shape: typescript_properties(typescript, "McpToolSettings")}

    assert diff_surfaces(py, ts, Exceptions()) == [
        "McpToolSettings options: at_most_once has no TypeScript counterpart",
        "McpToolSettings options: idempotent has no TypeScript counterpart",
        "McpToolSettings options: redact has no TypeScript counterpart",
    ]


@pytest.mark.parametrize(
    ("shape", "py_field"),
    [
        ("McpHttp options", "bearer_env"),
        ("McpStdio options", "env"),
        ("McpToolSettings options", "requires_approval"),
        ("Permissions options", "deny"),
        ("Rule options", "args"),
    ],
)
def test_python_surface_covers_mcp_and_permission_shapes(
    shape: str, py_field: str
) -> None:
    assert py_field in python_surface()[shape]


def test_python_surface_covers_workflow_options() -> None:
    assert {"max_concurrency", "on_failure", "sync_tool_threads"} <= python_surface()[
        "Workflow options"
    ]


def test_diff_reports_unlisted_and_stale() -> None:
    py = {
        "exports": frozenset({"Agent", "SQLiteStore", "only_in_python"}),
        "Agent options": frozenset({"trim_margin_pct", "sync_tool_threads"}),
    }
    ts = {
        "exports": frozenset({"Agent", "SqliteStore", "onlyInTypeScript"}),
        "Agent options": frozenset({"trimMarginPct"}),
    }
    exceptions = Exceptions(
        renames={
            "SQLiteStore": "SqliteStore",
            "sync_tool_threads": None,
            "connect_timeout_s": None,
        }
    )

    assert diff_surfaces(py, ts, exceptions) == [
        "exports: only_in_python has no TypeScript counterpart",
        "exports: onlyInTypeScript has no Python counterpart",
        "stale exception: connect_timeout_s",
    ]


def test_diff_reports_exception_made_stale_by_new_counterpart() -> None:
    py = {"Agent options": frozenset({"sync_tool_threads"})}
    ts = {"Agent options": frozenset({"syncToolThreads"})}

    assert diff_surfaces(py, ts, Exceptions(renames={"sync_tool_threads": None})) == [
        "stale exception: sync_tool_threads",
    ]
