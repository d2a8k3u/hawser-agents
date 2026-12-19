from check_third_party_notices import compiled_crates, listed_crates, unlisted_crates

CARGO_TREE = """\
hawser-agents-py v0.1.0 (/repo/crates/hawser-agents-py)
hawser-agents-core v0.1.0 (/repo/crates/hawser-agents-core)
saphyr-parser v0.4.1 (/repo/vendor/saphyr-parser)
serde_json v1.0.157
serde v1.0.230

hawser-agents-node v0.1.0 (/repo/crates/hawser-agents-node)
hawser-agents-core v0.1.0 (/repo/crates/hawser-agents-core) (*)
napi v3.17.0
serde v1.0.230 (*)
"""

NOTICES = """\
Rust crates compiled into the native modules.

MIT License

- `serde`: Copyright (c) the serde authors
- `serde_json`: Copyright (c) the serde_json authors

Permission is hereby granted, free of charge, to any person obtaining a copy
"""


def test_compiled_crates_are_the_third_party_crates_of_the_tree() -> None:
    assert compiled_crates(CARGO_TREE) == {
        "saphyr-parser",
        "serde_json",
        "serde",
        "napi",
    }


def test_unlisted_crates_are_compiled_crates_the_notices_do_not_name() -> None:
    unlisted = unlisted_crates(compiled_crates(CARGO_TREE), listed_crates(NOTICES))

    assert unlisted == ["napi", "saphyr-parser"]
