import ast
import json
import re
import runpy
from pathlib import Path

import pytest
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    openai_text,
    openai_tool_calls,
    tool_results_in,
)
from mypy import api as mypy_api

import hawser_agents.agent
from hawser_agents import ProviderConfig, Providers

REPO_ROOT = Path(__file__).resolve().parents[3]
DOCS = REPO_ROOT / "docs"
COMPOSITION = DOCS / "composition.md"
MYPY_CONFIG = REPO_ROOT / "sdk/python/pyproject.toml"
TYPED_SAMPLE_COUNT = 31
FENCE = re.compile(r"^```(\w*)\n(.*?)^```$", re.MULTILINE | re.DOTALL)
LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
EXTERNAL_LINK = re.compile(r"^(https?:|mailto:|#)")
EXAMPLE_MAX_LINES = 20
STALE_CLAIMS = re.compile(
    r"no multi-agent|single agent only|version 1 stores are current"
    r"|There is no cancel method|not published to a registry|let in-flight runs finish"
)
QUESTION = "Who wrote the first program?"
FACT = "Ada Lovelace, in 1843."
ANSWER = "Ada Lovelace wrote it."


def doc_files() -> list[Path]:
    return [
        REPO_ROOT / "README.md",
        REPO_ROOT / "CONTRIBUTING.md",
        REPO_ROOT / "SECURITY.md",
        REPO_ROOT / "CHANGELOG.md",
        REPO_ROOT / "vendor/README.md",
        REPO_ROOT / "sdk/python/README.md",
        REPO_ROOT / "sdk/typescript/README.md",
        *sorted(DOCS.glob("*.md")),
    ]


def python_samples(text: str) -> list[str]:
    return [body for language, body in FENCE.findall(text) if language == "python"]


def typed_sample_pages() -> dict[str, Path]:
    return {
        "readme": REPO_ROOT / "README.md",
        "python_readme": REPO_ROOT / "sdk/python/README.md",
        "typescript_readme": REPO_ROOT / "sdk/typescript/README.md",
        **{path.stem.replace("-", "_"): path for path in sorted(DOCS.glob("*.md"))},
    }


def first_python_block(path: Path) -> str:
    samples = python_samples(path.read_text(encoding="utf-8"))
    assert samples, f"{path} has no python block"
    return samples[0]


def relative_targets(text: str) -> list[str]:
    prose = FENCE.sub("", text)
    return [
        target.split("#", 1)[0]
        for target in LINK.findall(prose)
        if not EXTERNAL_LINK.match(target)
    ]


def offers_tools(request: RecordedRequest) -> bool:
    return bool(json.loads(request.body).get("tools"))


def reply_to(request: RecordedRequest) -> Reply:
    if not offers_tools(request):
        return openai_text(FACT)
    if tool_results_in(request) == 0:
        return openai_tool_calls(("call_1", "researcher", {"input": QUESTION}))
    return openai_text(ANSWER)


def test_python_samples_compile() -> None:
    samples = {
        path: python_samples(path.read_text(encoding="utf-8")) for path in doc_files()
    }

    assert all(samples.get(DOCS / f"{page}.md") for page in ("agents", "composition"))
    for path, sources in samples.items():
        for source in sources:
            compile(source, str(path), "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)


def test_python_samples_type_check(tmp_path: Path) -> None:
    samples = {
        tmp_path / f"{page}_{number}.py": source
        for page, path in typed_sample_pages().items()
        for number, source in enumerate(
            python_samples(path.read_text(encoding="utf-8")), start=1
        )
    }
    assert len(samples) == TYPED_SAMPLE_COUNT
    assert sum("type: ignore" in source for source in samples.values()) == 0
    for sample, source in samples.items():
        sample.write_text(source, encoding="utf-8")

    stdout, stderr, status = mypy_api.run(
        [
            "--config-file",
            str(MYPY_CONFIG),
            "--disable-error-code",
            "top-level-await",
            *map(str, samples),
        ]
    )

    assert status == 0, stdout + stderr


def test_relative_links_resolve() -> None:
    broken = [
        f"{path.relative_to(REPO_ROOT)} -> {target}"
        for path in doc_files()
        for target in relative_targets(path.read_text(encoding="utf-8"))
        if not (path.parent / target).exists()
    ]

    assert broken == []


def test_composition_example_runs_against_the_fake_provider(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    example = tmp_path / "example.py"
    example.write_text(first_python_block(COMPOSITION))

    with FakeProvider((), reply_to=reply_to) as fake:
        config = ProviderConfig(base_url=fake.url, api_key="sk-docs-example")
        monkeypatch.setattr(
            hawser_agents.agent, "Providers", lambda: Providers(openai=config)
        )
        runpy.run_path(str(example), run_name="docs_example")

    assert capsys.readouterr().out == f"{ANSWER}\n['researcher']\n"


def test_composition_example_fits_the_line_limit() -> None:
    source = first_python_block(COMPOSITION)

    assert len([line for line in source.splitlines() if line.strip()]) <= (
        EXAMPLE_MAX_LINES
    )


def test_docs_make_no_stale_claims() -> None:
    stale = [
        str(path.relative_to(REPO_ROOT))
        for path in doc_files()
        if STALE_CLAIMS.search(path.read_text(encoding="utf-8"))
    ]

    assert stale == []
