# Contributing

The repository holds one Rust core and two SDKs built on it. A change to behaviour usually touches the core and both SDKs, and the tests of all three must pass.

## Set up

You need:

- the Rust toolchain pinned in `rust-toolchain.toml` (`rustup toolchain install` reads it),
- Python 3.11 or newer and [uv](https://docs.astral.sh/uv/) 0.12.22 or newer,
- Node.js 24.20 or newer,
- Docker, for the Postgres tests.

Start the Postgres test server, a pgvector container bound to `127.0.0.1:55432`, and export its DSN:

```
scripts/pg-test.sh up
export HAWSER_AGENTS_PG_DSN=postgresql://postgres@127.0.0.1:55432/postgres
```

`pg-test.sh up` starts Postgres 17. Set `HAWSER_AGENTS_PG_MAJOR` to 15, 16, 17, 18 or 19 to test against another version; `up` then replaces a test server of a different version. CI runs 15, 17 and 19, and `pg-test.sh bench-up` always starts 17.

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

`uv sync` builds the native module. After a change to the Rust code, rebuild it with `uv sync --reinstall-package hawser-agents`. `ruff format` also checks the Python blocks in the Markdown files. An older uv refuses to run in `sdk/python` (`required-version` in `pyproject.toml`).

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

`package-check.sh` builds the wheel and the npm packages, installs them in a scratch directory and runs the quickstart examples against a fake provider. `upgrade-check.sh` runs the conformance tests of all three hosts, and migrates the store fixtures in `conformance/stores` with both SDKs and reads their runs back. The Rust host resumes every golden journal from each of its prefixes and checks the goldens against `conformance/golden-lock.txt`; the SDKs run every scenario against its goldens and resume the governance, composition and drift goldens.

## Keep the SDKs in step

The public API of both SDKs is the same, with each language's naming. `scripts/check_parity.py` compares the two, and `scripts/parity-exceptions.txt` lists the intended differences with a reason each. The scenarios in `conformance/` run in both SDKs and must produce the golden journals byte for byte.

The docs in `docs/` cover both SDKs. The doc tests compile and type-check every Python block, type-check every TypeScript block, run the composition examples against a fake provider and check every relative link. Each Python block is type-checked on its own, so it needs its own imports and definitions.

## Add a conformance scenario

A scenario is one JSON file in `conformance/<suite>/scenarios/`, where the suite is `core`, `providers`, `governance`, `composition` or `drift`; start from a scenario of the same suite. A recorded provider reply that it names in `body_file` goes in `conformance/providers/provider/`, and an agent file in `conformance/<suite>/agents/`. The Rust host and both SDKs find the scenario there and run it. Then write its golden journals:

```
cargo run -p hawser-agents-host-rust --bin bless
```

`bless` drives every scenario, checks its `expect` block, writes the golden journals and adds a line for each new golden to `conformance/golden-lock.txt`. It also rewrites the bench fixtures in `conformance/bench`. Commit the scenario with its fixtures, goldens and lock lines.

A golden that is in the lock never changes. Replay compares a resumed run with its journal byte for byte, so a changed golden means that unfinished runs of earlier releases stop resuming. `bless` refuses such a change and writes nothing. Only a new major release may make one (see [Versioning](docs/versioning.md)). For that release, delete the golden's line from `golden-lock.txt`, run `bless` again, and start the changelog entry with the step that keeps users' runs working.

`conformance/encryption/vectors.json` only grows: rows that earlier releases sealed must keep opening. A change to the sealed format is a new envelope version that the SDKs read next to the old one. The two newer-envelope cases are the exception: they use the first tag that no release reads (`hae3`), so a new envelope version moves them to the next tag.

A drift scenario checks that a run recorded by an earlier release still resumes. It adds `recorded_runtime` to the scenario: the runtime settings (such as retry backoff and the context window) that produced the early journal entries, while `start.agent.runtime` is what the golden pins in `run_started`. `bless` runs the scenario with `recorded_runtime` and splices the pinned `run_started` into the golden. The SDKs and the Rust host only resume a drift golden from every prefix and never drive it fresh. `conformance/drift/tamper.json` lists journal edits that resume must reject, each with the error kind and sequence number it must report.

## Live checks

`sdk/python/live` and `sdk/typescript/live` hold checks against real providers. They are not part of CI, they need a provider key and they cost money. Each reads the model from `HAWSER_AGENTS_EXAMPLE_MODEL`:

```
cd sdk/python
HAWSER_AGENTS_EXAMPLE_MODEL=gpt-5.5 OPENAI_API_KEY=... uv run python live/live_two_tools.py
```

## Benchmarks

`scripts/bench-gate.sh` runs the store and SDK benchmarks against their budgets. It needs Docker and an otherwise idle machine. Before the Python load benchmark the gate also checks the host's 1-minute load average. Its exit code says what happened:

| Exit | Meaning |
| --- | --- |
| 0 | Every round passed. |
| 1 | A budget is exceeded or a load target is missed. |
| 2 | A bad argument, a missing command or an unreadable host load. |
| 3 | In every attempt of some round, other containers used more than 50% CPU or the host load was above 0.2 per CPU. Run it again on an idle machine. |
| 4 | A benchmark, `docker stats` or the benchmark Postgres failed. |

A build that fails before the benchmarks ends the gate with the build tool's own code.

`HAWSER_AGENTS_BUDGET_SCALE` multiplies every upper limit the benchmarks check against. It defaults to 1.0 and must be a decimal number above 0. Minimum targets, such as throughput and recall, are not scaled.

The gate starts its own Postgres, `hawser-agents-pg-bench` on `127.0.0.1:55433`, with its data on tmpfs and `fsync=off`, and removes it when it ends. It needs no `HAWSER_AGENTS_PG_DSN` and measures the SDK, not the disk. To measure appends against a Postgres that writes to disk, run:

```
export HAWSER_AGENTS_PG_DSN="$(scripts/pg-test.sh up)"
cd sdk/python
uv run python bench_sdk.py --only append_latency,append_throughput
```

## Commits and pull requests

Commit subjects follow [Conventional Commits](https://www.conventionalcommits.org/): `fix(core): ...`, `feat(python): ...`, `docs: ...`. A pull request runs the CI workflow on Linux and macOS; it must pass before review.

## Release a version

The Python and npm packages share one version. A release reaches `main` through a pull request, and a tag on `main` publishes it.

1. Pick the version number by [Versioning](docs/versioning.md). On a release branch, raise the version in `Cargo.toml` (`workspace.package.version`), `sdk/python/pyproject.toml`, `sdk/typescript/package.json` and every `sdk/typescript/npm/<platform>/package.json`, then update the lockfiles with uv 0.12.22 or newer:

   ```
   cargo update --workspace
   (cd sdk/python && uv lock)
   (cd sdk/typescript && npm install --package-lock-only)
   ```

   Also point the repository links in `sdk/python/README.md` and `sdk/typescript/README.md` at `v<version>`. `scripts/check_versions.py` fails while a manifest or one of these links differs.
2. Add a `## <version> (<date>)` section to `CHANGELOG.md` with the user-visible changes. Every release says there whether unfinished runs of the previous version resume on it. They stop resuming when a release changes what replay still compares: permission verdicts, tool or hand-off limits, child admission, workflow logic, or the shape, order or encoding of journal entries (see [Upgrade the SDK](docs/stores.md#upgrade-the-sdk)). Such a change goes only into a new major release, and its section says so first, with the step that keeps users' runs working. The section becomes the GitHub Release notes.
3. Run `scripts/bench-gate.sh` on an otherwise idle machine with `HAWSER_AGENTS_BUDGET_SCALE` unset (see [Benchmarks](#benchmarks)). Continue only when it exits with 0. On 3, run it again. On any other code, stop and fix the cause.
4. Open a pull request into `main` and merge it once the required checks pass.
5. Before you tag, run the release checks on the merge commit of the pull request. `main` can move between the check and the tag, so work with that commit's sha, which the first command prints. Each check must exit with 0, and the last one prints the release notes:

   ```
   gh pr view <number> --json mergeCommit --jq .mergeCommit.oid
   git fetch origin
   git switch --detach <sha>
   python3 scripts/check_versions.py --tag v<version>
   python3 scripts/check_tag_on_main.py
   python3 scripts/release_notes.py --tag v<version>
   ```

6. Tag that commit and push the tag:

   ```
   git tag v<version> <sha>
   git push origin v<version>
   ```

   The Release workflow runs CI again and builds the wheels, the sdist and the npm binaries.
7. Approve the `pypi` and `npm` deployments in the workflow run. The workflow publishes to PyPI and npm through trusted publishing, with provenance, then creates the GitHub Release `v<version>`. A release that already exists is left unchanged.
8. Check that `gh release view v<version>` shows the `CHANGELOG.md` notes.

### Publishing settings

Publishing depends on these settings in GitHub, PyPI and npm, which the repository cannot hold:

- The GitHub environments `pypi` and `npm` each require at least one reviewer and allow deployments only from tags that match `v*`.
- A tag ruleset on `refs/tags/v*` restricts creating, updating and deleting tags, and only the admin role bypasses it. Release tags are therefore pushed by an admin.
- The trusted publisher on PyPI is bound to the `pypi` environment, and the trusted publisher of each npm package to the `npm` environment.

The Release workflow refuses a tagged commit that is not on `main`. The check runs from the tagged commit's own workflow, so it catches a tag put on the wrong commit by mistake, but not a tag on a commit that does not contain the check. The ruleset, the environment rules and the trusted publisher bindings are what stop an unwanted release.
