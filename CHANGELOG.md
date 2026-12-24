# Changelog

## Unreleased

- `gpt-6-astra`, `gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6.2-astra` and `gpt-6.2-sol` run tools through the OpenAI Responses API, where they raised `StartError` at the start. See [Choose a model](docs/providers.md#choose-a-model).
- `Agent.stream_events` (`streamEvents` in TypeScript) yields tool calls while the model writes them, besides the text. `stream` is unchanged. See [Stream tool calls and child agents](docs/streaming.md#stream-tool-calls-and-child-agents).
- `stream_events(..., children=True)` (`{ children: true }`) also yields the events of child agents, wrapped in `ChildEvent`. It is off by default.
- `stream` and `stream_events` (`streamEvents`) yield a `StepEnd` after a reply that only calls agent tools or hands off, as they do after other tool calls. Before, the text of that reply ran into the next reply's text, and the next reply numbered its tool calls from 0 without a boundary in between.
- The `StartError` for `gemini-4-live` models says why they are refused: the Live API is a realtime audio session, and the SDK calls models one request at a time.
- With `capture_content` (`captureContent`) on, `gen_ai.input.messages`, `gen_ai.output.messages`, `gen_ai.system_instructions`, `gen_ai.tool.definitions`, `gen_ai.tool.call.arguments` and `gen_ai.tool.call.result` are structured values, where they were strings. Input and output messages have the OpenTelemetry GenAI shape instead of the provider's request and reply bodies, without reasoning. Update anything that parses these attributes. See [Captured content](docs/observability.md#captured-content).
- `gen_ai.tool.definitions` is on each `chat` span, with the tools as offered to the model, where it was on `invoke_agent`.
- TypeScript: `@opentelemetry/api` `^1.10.0` is a peer dependency, where `^1.9.1` was a dependency. It conflicts with OpenTelemetry JS SDK 2.x, so upgrade to SDK 3.x.
- MCP servers that speak protocol version 2025-11-25 work over stdio and HTTP, besides 2026-07-28. See [Protocol versions](docs/mcp.md#protocol-versions).
- MCP calls and tool listings that never reached the server are sent again, up to 3 attempts in total. Set `McpToolSettings(idempotent=True)` (`{ idempotent: true }`) on a tool to also retry its calls after a broken connection. Retries log `mcp_retried` at WARNING. See [Retries](docs/mcp.md#retries).
- `SQLiteStore` and `PostgresStore` (`SqliteStore` and `PostgresStore` in TypeScript) can encrypt journal entries with AES-256-GCM. Pass `JournalEncryption(keys)` as `encryption` in Python, `{ encryption: { keys } }` in TypeScript. It is opt-in. Python needs the `encryption` extra, `pip install "hawser-agents[encryption]"`. The new errors are `JournalKeyMissing` and `JournalTampered`; an entry in a newer encryption format raises `JournalIncompatible`. See [Encrypt the journal](docs/stores.md#encrypt-the-journal).
- A database with sealed entries cannot be read by earlier releases, so enabling encryption is one-way for them. Rows written before you set a key stay plaintext and are rejected with `JournalTampered` unless you set `allow_plaintext_rows` (`allowPlaintextRows`).
- Sealed entries are larger: SQLite rows grow by about a third, and Postgres rows over about 2 kB lose compression, so JSON that compressed 2.3 times takes about 3 times the space. See [Storage](docs/stores.md#storage).
- Sealed entries also bind the run's parent link, journal version and closed state, so reading a run whose values were edited in the store raises `JournalTampered`. See [Encryption at rest](docs/journal.md#encryption-at-rest).
- Start a new run when a write raises `JournalSealCap`: with journal encryption, a run holds at most 2^30 entries.
- `PostgresStore` commits its writes durably and no longer raises `StoreMisconfigured` for `synchronous_commit = off`; where you set it off, these writes now wait for the local WAL flush. See [Postgres settings](docs/stores.md#postgres-settings).
- `PostgresStore` supports Postgres 15 to 19.
- Unfinished runs of earlier releases with journal version 1 or 2 resume on this version once you have run `hawser-agents-migrate`. A retry, its delay, a fallback, a history trim and a context-too-large stop that the journal records are repeated as recorded, so a release that encodes requests differently still resumes the run; budget stops are worked out again from the budgets and the usage in the journal; decisions the journal does not hold yet are made by this release. Runs still fail with `JournalError` when your code changed inputs or a release changed permission verdicts, tool or hand-off limits, child admission or workflow logic, and unfinished runs with journal version 0 raise `JournalIncompatible`. A release older than this one cannot resume a run that this release continued with a different decision. See [Upgrade the SDK](docs/stores.md#upgrade-the-sdk).
- The store schema is version 2. Stop your app and run `hawser-agents-migrate` before you upgrade: this release refuses a version 1 store with `StoreSchemaOutdated`, and older releases refuse a version 2 store. There is no step back, restore a backup instead. See [Migrate the store schema](docs/stores.md#migrate-the-store-schema).
- `Agent` and `Workflow` have `list_runs`, `delete_tree` and `purge_runs` (`listRuns`, `deleteTree` and `purgeRuns` in TypeScript) for listing runs, deleting a run tree and purging old runs. TypeScript exports the option types `ListRunsOptions` and `PurgeOptions`. See [List, delete and purge runs](docs/stores.md#list-delete-and-purge-runs).
- `RunNotDeletable` is raised by `delete_tree` for a tree with an open run or for a child run.
- To erase a user's data, delete the facts with `memory.delete`, then the run tree with `delete_tree`. See [Erase a user's memory](docs/memory.md#erase-a-users-memory).
- `tree_run_ids` lists the root first and then the runs in the order they were created, where it listed them in the order they started. It reads the stored run links, so it also works on a journal that no longer replays. It raises `TypeError` on a custom `Store`.
- SQLite zeroes deleted content and removes it from the database file and the `-wal` file when a delete or purge batch ends.
- Python logs `run_stopped` at WARNING when a run stops with `handoff_limit` or `step_failed`, before the INFO event of that name. Alerting on WARNING now sees those runs.
- TypeScript provider calls have a connect limit of 5 s (`connectTimeoutS`), where the fixed limit was 10 s. Raise `connectTimeoutS` on networks where connecting is slow.
- TypeScript `McpHttp` has a connect limit of 10 s (`connectTimeoutS`); it had none.
- TypeScript `Providers.close()` closes the HTTP connections, like `aclose()` in Python.
- TypeScript `Agent` and `Workflow` `close()` also close the `Providers` the SDK created for them, as Python already did.
- TypeScript `https` provider and `McpHttp` calls honour `HTTPS_PROXY` and `NO_PROXY` without `NODE_USE_ENV_PROXY`.
- TypeScript `http` calls (loopback only) are never sent through a proxy, also with `NODE_USE_ENV_PROXY` set.
- TypeScript rejects a provider API key that ends in a newline or contains a DEL character with `StartError` at check time.
- Python log records now carry the fields in the message, as `event key=value ...` (for example `sdk_error run_id=refund-1234 tenant=acme class=RunNotFound`), where the message was the event name alone. A filter on `record.getMessage() == "sdk_error"` stops matching: use `record.event`. The tenant now appears in default log output, so use tenant ids that are not personal data unless your log sink may hold them.
- `sdk_error` is logged at DEBUG in both SDKs, where it was a warning. The SDK raises the error to you, so log it where you catch it. The span keeps `error.type` and the error status.
- `Providers` raises `TypeError` for a provider argument that is not a `ProviderConfig`, for example `Providers(local=None)`.
- `RunResult.failure` (a `ProviderFailure` with `status`, `code` and `text`) reports why a model failure suspended a run. `text` is the provider's error message, on the result returned by the call that hit the failure only. Treat it as untrusted text. See [Run results](docs/agents.md#run-results).
- Python `@tool(description=...)` sets the tool description instead of the docstring.
- TypeScript infers the argument types of `execute` from a literal `parameters` schema, so `execute: async ({ orderId }) => ...` needs no annotation. This needs TypeScript 5.0 or later in your project. A schema in a `JsonObject` variable still gives `JsonObject` arguments.
- TypeScript throws `RangeError` when you construct an object with a timeout above 2147483 s (about 24.8 days), the longest a Node timer can wait. Python has no cap.
- Both SDKs refuse a proxy in `HTTPS_PROXY` or `https_proxy` (in Python also `ALL_PROXY` or `all_proxy`) that is not `http://` or `https://`, such as `socks5://`, with `StartError`. This includes a SOCKS proxy that Python could use with `socksio` installed. Use an HTTP or HTTPS proxy.
- TypeScript `InMemoryStore` rejects the `encryption` option with `TypeError`. It keeps journals in memory and does not encrypt them.
- TypeScript reads the proxy variables as Python does: a set `https_proxy` or `no_proxy` wins over its uppercase twin, even when it is empty. With `https_proxy=""` and `HTTPS_PROXY` set, calls now connect directly.
- Python `@tool(name=...)` sets the tool name instead of the function name.
- A TypeScript object literal typed `RunResult`, such as a test double, needs a `failure` property. It can be `undefined`.
- Working on the Python SDK needs uv 0.12.22 or newer.
- `Agent` and `Workflow`, also through `from_file` (`fromFile`), take an `approval_authorizer` (`approvalAuthorizer`) that decides who may approve. When it returns anything but `True`, `approve` and `deny` raise `ApprovalUnauthorized` and write nothing. Without one, anyone who can reach the store can still approve. See [Who may approve](docs/stores.md#who-may-approve).
- Registered secrets are also redacted when they are written in base64, hex, percent-encoding or JSON escapes, so text that showed such a form now shows `[REDACTED:name]`. A run uses more memory for this, up to 45 times the length of a secret plus 2 KB for each secret. Entries journaled by earlier releases are not rewritten. See [Secrets](docs/journal.md#secrets).
- A tool marked with `at_most_once` (`atMostOnce`), in code or in the MCP tool settings, is not run again after a crash; the model is told the call was interrupted. Runs that offer such a tool cannot be resumed by releases before 1.0.0. See [Run a tool at most once](docs/agents.md#run-a-tool-at-most-once).

Once the store is migrated, unfinished runs resume on this version as described in the first entry.

## 0.1.2 (2026-12-20)

The READMEs on PyPI and npm show how to resume and approve a run, and the TypeScript quickstart tool declares its `query` parameter, so the model is told to send it. The SDKs are unchanged, so unfinished runs of 0.1.1 resume on 0.1.2.

## 0.1.1 (2026-12-19)

The npm packages are published from GitHub Actions with provenance, like the Python package. The SDKs are unchanged, so unfinished runs of 0.1.0 resume on 0.1.1.

## 0.1.0 (2026-12-19)

First public release of the Python and TypeScript SDKs. See the [README](README.md) for what they do and the [docs](docs/agents.md) for how to use them.
