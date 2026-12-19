# Contributing

The repository holds one Rust core and two SDKs built on it. A change to behaviour usually touches the core and both SDKs, and the tests of all three must pass.

## Set up

You need:

- the Rust toolchain pinned in `rust-toolchain.toml` (`rustup toolchain install` reads it),
- Python 3.11 or newer and [uv](https://docs.astral.sh/uv/),
- Node.js 24.20 or newer,
- Docker, for the Postgres tests.

Start the Postgres test server, a pgvector container bound to `127.0.0.1:55432`, and export its DSN:

```
scripts/pg-test.sh up
export HAWSER_AGENTS_PG_DSN=postgresql://postgres@127.0.0.1:55432/postgres
```

`scripts/pg-test.sh down` stops it. Tests that need Postgres fail while `HAWSER_AGENTS_PG_DSN` is unset. To run everything else without Docker, set `HAWSER_AGENTS_SKIP_POSTGRES=1`; the Postgres tests are then skipped.

## Run the checks

These are the checks CI runs.

The core:

```
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
scripts/check-core-deps.sh
scripts/check-schemas.sh
python3 scripts/check_versions.py
python3 scripts/check_third_party_notices.py
```

`check_third_party_notices.py` fails when a crate compiled into the native modules is missing from `THIRD_PARTY_NOTICES`. Add the crate with its copyright holders under its license (and that license's text if it is a new one), then copy the file to `sdk/python` and every `sdk/typescript/npm/<platform>`; `package-check.sh` fails while a copy differs.

The Python SDK, from `sdk/python`:

```
uv sync
uv run pytest -q
uv run ruff check . ../../scripts
uv run ruff format --check . ../../scripts ../../docs ../../README.md
uv run mypy
uv run python ../../scripts/check_parity.py
```

`uv sync` builds the native module. After a change to the Rust code, rebuild it with `uv sync --reinstall-package hawser-agents`. `ruff format` also checks the Python blocks in the Markdown files.

The TypeScript SDK, from `sdk/typescript`:

```
npm ci
npm run build:native
npm run build:native:probe
npm run build
npm run typecheck
npm test
```

The panic tests load a second build of the addon from `native-probe/`, which `npm run build:native:probe` makes.

The packages and stores, from the repository root:

```
scripts/package-check.sh
scripts/upgrade-check.sh --pg-dsn-env HAWSER_AGENTS_PG_DSN
```

`package-check.sh` builds the wheel and the npm packages, installs them in a scratch directory and runs the quickstart examples against a fake provider. `upgrade-check.sh` checks that no golden journal changed against `conformance/golden-lock.txt`, and that the store fixtures in `conformance/stores` migrate with both SDKs and their runs still read back.

## Keep the SDKs in step

The public API of both SDKs is the same, with each language's naming. `scripts/check_parity.py` compares the two, and `scripts/parity-exceptions.txt` lists the intended differences with a reason each. The scenarios in `conformance/` replay in both SDKs and must produce the golden journals byte for byte.

The docs in `docs/` cover both SDKs. The doc tests compile every Python block, type-check every TypeScript block, run the composition examples against a fake provider and check every relative link.

## Live checks

`sdk/python/live` and `sdk/typescript/live` hold checks against real providers. They are not part of CI, they need a provider key and they cost money. Each reads the model from `HAWSER_AGENTS_EXAMPLE_MODEL`:

```
cd sdk/python
HAWSER_AGENTS_EXAMPLE_MODEL=gpt-5.5 OPENAI_API_KEY=... uv run python live/live_two_tools.py
```

## Benchmarks

`scripts/bench-gate.sh` runs the store and SDK benchmarks against their budgets. It needs an otherwise idle machine and Docker, and exits with 3 when other processes use too much CPU to measure.

## Commits and pull requests

Commit subjects follow [Conventional Commits](https://www.conventionalcommits.org/): `fix(core): ...`, `feat(python): ...`, `docs: ...`. A pull request runs the CI workflow on Linux and macOS; it must pass before review.

## Release a version

The Python and npm packages share one version.

1. Raise it in `Cargo.toml` (`workspace.package.version`), `sdk/python/pyproject.toml`, `sdk/typescript/package.json` and every `sdk/typescript/npm/<platform>/package.json`, then update the lockfiles:

   ```
   cargo update --workspace
   (cd sdk/python && uv lock)
   (cd sdk/typescript && npm install --package-lock-only)
   ```

   `scripts/check_versions.py` fails while any manifest differs.
2. Add the version, its date and its user-visible changes to `CHANGELOG.md`, and say whether unfinished runs of the previous version resume on it. They do not when the release changes what replay compares, such as retry, fallback, trimming or request encoding (see [Upgrade the SDK](docs/stores.md#upgrade-the-sdk)); then say so first, with the step that keeps users' runs working.
3. Commit, push to `main` and wait for CI to pass.
4. Push a tag `v<version>`. The Release workflow runs CI again, builds the wheels, the sdist and the npm binaries, and publishes them to PyPI and npm through trusted publishing, with provenance.
