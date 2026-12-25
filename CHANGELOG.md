# Changelog

## 1.0.0 (2026-12-25)

To upgrade from 0.1.x, stop your app, back up the store, install 1.0.0, run `hawser-agents-migrate` and start the app. Unfinished runs of 0.1.x with journal version 1 or 2 then resume. The store schema is version 2, and 1.0.0 refuses a version 1 store with `StoreSchemaOutdated`. See [Upgrade the SDK](docs/stores.md#upgrade-the-sdk) and [Migrate the store schema](docs/stores.md#migrate-the-store-schema).

Some runs still fail to resume. They raise `JournalError` when your code changed inputs or a release changed permission verdicts, tool or hand-off limits, child admission or workflow logic, and unfinished runs with journal version 0 raise `JournalIncompatible`. A retry, its delay, a fallback, a history trim and a context-too-large stop that the journal records are repeated as recorded, so a release that encodes requests differently still resumes the run. Budget stops are worked out again from the budgets and the usage in the journal, and 1.0.0 makes the decisions the journal does not hold yet.

The only way back to 0.1.x is the backup, and restoring it loses every run made after it. 0.1.x refuses a migrated store and cannot read sealed entries, so enabling encryption is one-way. It also cannot continue a run that 1.0.0 continued with a different decision, a run with tools on a model called through the OpenAI Responses API, or a run that offers an at-most-once tool.

### Change your code or setup

- Update anything that parses captured GenAI attributes. With `capture_content` (`captureContent`) on, `gen_ai.input.messages`, `gen_ai.output.messages`, `gen_ai.system_instructions`, `gen_ai.tool.definitions`, `gen_ai.tool.call.arguments` and `gen_ai.tool.call.result` are structured values, where they were strings. Input and output messages have the OpenTelemetry GenAI shape instead of the provider's request and reply bodies, without reasoning. See [Captured content](docs/observability.md#captured-content).
- Read `gen_ai.tool.definitions` from each `chat` span, where it was on `invoke_agent`. It holds the tools as offered to the model.
- TypeScript: upgrade to OpenTelemetry JS SDK 3.x. `@opentelemetry/api` `^1.10.0` is a peer dependency, where `^1.9.1` was a dependency, and it conflicts with OpenTelemetry JS SDK 2.x.
- Check your Postgres writes if you set `synchronous_commit = off`: `PostgresStore` commits its writes durably, so these writes now wait for the local WAL flush. It no longer raises `StoreMisconfigured` for that setting. See [Postgres settings](docs/stores.md#postgres-settings).
- Check code that depends on the order of `tree_run_ids`. It lists the root first and then the runs in the order they were created, where it listed them in the order they started. It reads the stored run links, so it also works on a journal that no longer replays. It raises `TypeError` on a custom `Store`.
- Check your WARNING alerts: Python logs `run_stopped` at WARNING when a run stops with `handoff_limit` or `step_failed`, before the INFO event of that name. Alerting on WARNING now sees those runs.
- Raise `connectTimeoutS` on TypeScript provider calls on networks where connecting is slow. The connect limit is 5 s, where the fixed limit was 10 s.
- Check TypeScript `McpHttp` servers that are slow to connect. `McpHttp` has a connect limit of 10 s (`connectTimeoutS`); it had none.
- Check `HTTPS_PROXY` and `NO_PROXY` for TypeScript: `https` provider and `McpHttp` calls honour them without `NODE_USE_ENV_PROXY`.
- Check your TypeScript provider API keys: one that ends in a newline or contains a DEL character is rejected with `StartError` at check time.
- Change Python log filters that match the whole message. Log records carry the fields in the message, as `event key=value ...` (for example `sdk_error run_id=refund-1234 tenant=acme class=RunNotFound`), where the message was the event name alone. A filter on `record.getMessage() == "sdk_error"` stops matching: use `record.event`. The tenant now appears in default log output, so use tenant ids that are not personal data unless your log sink may hold them.
- Log `sdk_error` yourself where you catch the SDK's errors. Both SDKs log it at DEBUG, where it was a warning. The span keeps `error.type` and the error status.
- Check the provider arguments you pass to `Providers`. One that is not a `ProviderConfig`, for example `Providers(local=None)`, raises `TypeError`.
- Keep TypeScript timeouts at or below 2147483 s (about 24.8 days), the longest a Node timer can wait. Constructing an object with a longer one throws `RangeError`. Python has no cap.
- Use an HTTP or HTTPS proxy. Both SDKs refuse a proxy in `HTTPS_PROXY` or `https_proxy` (in Python also `ALL_PROXY` or `all_proxy`) that is not `http://` or `https://`, such as `socks5://`, with `StartError`. This includes a SOCKS proxy that Python could use with `socksio` installed.
- Check your lowercase proxy variables for TypeScript, which reads them as Python does: a set `https_proxy` or `no_proxy` wins over its uppercase twin, even when it is empty. With `https_proxy=""` and `HTTPS_PROXY` set, calls now connect directly.
- Add a `failure` property to TypeScript object literals typed `RunResult`, such as test doubles. It can be `undefined`.
- Add `atMostOnce` to hand-written TypeScript objects typed `Tool`. `tool()` sets it for you.

### Added

- `gpt-6-astra`, `gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6.2-astra` and `gpt-6.2-sol` run tools through the OpenAI Responses API, where they raised `StartError` at the start. See [Choose a model](docs/providers.md#choose-a-model).
- `Agent.stream_events` (`streamEvents` in TypeScript) yields tool calls while the model writes them, besides the text. `stream` is unchanged. See [Stream tool calls and child agents](docs/streaming.md#stream-tool-calls-and-child-agents).
- `stream_events(..., children=True)` (`{ children: true }`) also yields the events of child agents, wrapped in `ChildEvent`. It is off by default.
- MCP servers that speak protocol version 2025-11-25 work over stdio and HTTP, besides 2026-07-28. See [Protocol versions](docs/mcp.md#protocol-versions).
- MCP calls and tool listings that never reached the server are sent again, up to 3 attempts in total. Set `McpToolSettings(idempotent=True)` (`{ idempotent: true }`) on a tool to also retry its calls after a broken connection. Retries log `mcp_retried` at WARNING. See [Retries](docs/mcp.md#retries).
- `SQLiteStore` and `PostgresStore` (`SqliteStore` and `PostgresStore` in TypeScript) can encrypt journal entries with AES-256-GCM. Pass `JournalEncryption(keys)` as `encryption` in Python, `{ encryption: { keys } }` in TypeScript. It is opt-in. Python needs the `encryption` extra, `pip install "hawser-agents[encryption]"`. The new errors are `JournalKeyMissing` and `JournalTampered`; an entry in a newer encryption format raises `JournalIncompatible`. See [Encrypt the journal](docs/stores.md#encrypt-the-journal).
- With encryption on, rows written before you set a key stay plaintext and are rejected with `JournalTampered` unless you set `allow_plaintext_rows` (`allowPlaintextRows`).
- Sealed entries are larger: SQLite rows grow by about a third, and Postgres rows over about 2 kB lose compression, so JSON that compressed 2.3 times takes about 3 times the space. See [Storage](docs/stores.md#storage).
- Sealed entries also bind the run's parent link, journal version and closed state, so reading a run whose values were edited in the store raises `JournalTampered`. See [Encryption at rest](docs/journal.md#encryption-at-rest).
- Start a new run when a write raises `JournalSealCap`: with journal encryption, a run holds at most 2^30 entries.
- `PostgresStore` supports Postgres 15 to 19.
- `Agent` and `Workflow` have `list_runs`, `delete_tree` and `purge_runs` (`listRuns`, `deleteTree` and `purgeRuns` in TypeScript) for listing runs, deleting a run tree and purging old runs. TypeScript exports the option types `ListRunsOptions` and `PurgeOptions`. See [List, delete and purge runs](docs/stores.md#list-delete-and-purge-runs).
- `RunNotDeletable` is raised by `delete_tree` for a tree with an open run or for a child run.
- To erase a user's data, delete the facts with `memory.delete`, then the run tree with `delete_tree`. See [Erase a user's memory](docs/memory.md#erase-a-users-memory).
- SQLite zeroes deleted content and removes it from the database file and the `-wal` file when a delete or purge batch ends.
- `RunResult.failure` (a `ProviderFailure` with `status`, `code` and `text`) reports why a model failure suspended a run. `text` is the provider's error message, on the result returned by the call that hit the failure only. Treat it as untrusted text. See [Run results](docs/agents.md#run-results).
- Python `@tool(description=...)` sets the tool description instead of the docstring.
- TypeScript infers the argument types of `execute` from a literal `parameters` schema, so `execute: async ({ orderId }) => ...` needs no annotation. This needs TypeScript 5.0 or later in your project. A schema in a `JsonObject` variable still gives `JsonObject` arguments.
- TypeScript `InMemoryStore` rejects the `encryption` option with `TypeError`. It keeps journals in memory and does not encrypt them.
- Python `@tool(name=...)` sets the tool name instead of the function name.
- `Agent` and `Workflow`, also through `from_file` (`fromFile`), take an `approval_authorizer` (`approvalAuthorizer`) that decides who may approve. When it returns anything but `True`, `approve` and `deny` raise `ApprovalUnauthorized` and write nothing. Without one, anyone who can reach the store can still approve. See [Who may approve](docs/stores.md#who-may-approve).
- A tool marked with `at_most_once` (`atMostOnce`), in code or in the MCP tool settings, is not run again after a crash; the model is told the call was interrupted. A run keeps the setting it started with, also when an MCP tool is later changed to `idempotent`. See [Run a tool at most once](docs/agents.md#run-a-tool-at-most-once).

### Changed

- The `StartError` for `gemini-4-live` models says why they are refused: the Live API is a realtime audio session, and the SDK calls models one request at a time.
- TypeScript `http` calls (loopback only) are never sent through a proxy, also with `NODE_USE_ENV_PROXY` set.
- Working on the Python SDK needs uv 0.12.22 or newer.
- Registered secrets are also redacted when they are written in base64, hex, percent-encoding or JSON escapes, so text that showed such a form now shows `[REDACTED:name]`. In tool-call arguments, a value holding `"` or `\` is also redacted when only some of those characters are escaped. A run uses more memory for this, up to 45 times the length of a secret plus 2 KB for each secret, and up to 32 KB for each run on top. Entries journaled by earlier releases are not rewritten. See [Secrets](docs/journal.md#secrets).

### Fixed

- `stream` and `stream_events` (`streamEvents`) yield a `StepEnd` after a reply that only calls agent tools or hands off, as they do after other tool calls. Before, the text of that reply ran into the next reply's text, and the next reply numbered its tool calls from 0 without a boundary in between.
- TypeScript `Providers.close()` closes the HTTP connections, like `aclose()` in Python.
- TypeScript `Agent` and `Workflow` `close()` also close the `Providers` the SDK created for them, as Python already did.

## 0.1.2 (2026-12-20)

The READMEs on PyPI and npm show how to resume and approve a run, and the TypeScript quickstart tool declares its `query` parameter, so the model is told to send it. The SDKs are unchanged, so unfinished runs of 0.1.1 resume on 0.1.2.

## 0.1.1 (2026-12-19)

The npm packages are published from GitHub Actions with provenance, like the Python package. The SDKs are unchanged, so unfinished runs of 0.1.0 resume on 0.1.1.

## 0.1.0 (2026-12-19)

First public release of the Python and TypeScript SDKs. See the [README](README.md) for what they do and the [docs](docs/agents.md) for how to use them.
