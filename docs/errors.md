# Errors

Every error derives from `HawserAgentsError`. Python raises them; TypeScript rejects or throws them. Names and fields follow each language's case: `run_ids` is `runIds` in TypeScript.

| Error | When | What to do |
| --- | --- | --- |
| `StartError` | The run is rejected before anything runs: blank input, a bad tool name or schema, an unknown model without a `models` entry, a Responses-only model with tools, a payload nested deeper than 64 levels, an unsafe or malformed base URL, an unusable API key, an environment proxy with an unsupported scheme (see [Proxies](providers.md#proxies)), a secret outside its bounds, a deny rule with no target, an MCP `tools` key that names no tool the server lists, a tree deeper than 5 levels, two different agents with one name, a handoff to an unknown agent, a secret name bound to two values in one tree (`secret_conflict`), a run id that starts with `c-` (`reserved_run_id`), or a run whose agents hold memory and that has no tenant (`memory_requires_tenant`). | Fix the configuration. Nothing was stored. |
| `AgentCycle` | A start document has agents calling each other as tools in a loop. Agents built in code cannot form one; an agent file with a loop raises `AgentFileError`. A `StartError`. | Break the loop. |
| `InvalidWorkflow` | A workflow definition breaks a rule; `path` and `problem` say where. A `StartError`. | Fix the workflow. Nothing was stored. |
| `McpServerUnavailable` | A server of the agent could not be reached or listed at the start. A `StartError`. | Fix or restore the server. Nothing was stored. |
| `McpLegacyServer` | A server does not speak the MCP protocol version the SDK uses. A `StartError`. | Upgrade the server. |
| `AgentFileError` | An agent file is unreadable, invalid, or names a tool or server you did not pass; `path` and `problem` say where. | Fix the file. |
| `MissingApiKey` | No key in the provider configuration or the environment for a provider the run uses. | Set the key. |
| `AmbiguousApproval` | `approve` or `deny` for a call id that waits in more than one run of the tree; `run_ids` lists them. | Decide on the run id of the child you mean. |
| `ApprovalNotPending` | `approve` or `deny` for a call id that is not waiting. | Read the pending approvals from the latest result. |
| `RunConflict` | `run` with an existing run id, or another process took over the run while this one was writing. | Use a new run id. If the run is owned elsewhere, stop working on it here. |
| `RunCancelled` | TypeScript only: the `signal` passed to the call aborted; `runId` says which run. | Call `resume` to continue. |
| `RunNotFound` | `resume`, `approve`, `deny`, `get`, `close_run`, `tree_run_ids` or `delete_tree` with a run id that does not exist for this tenant. | Check the id, the tenant and the store. |
| `RunNotDeletable` | `delete_tree` on a tree that has an open run (`reason` is `open_run` and `run_id` is the open run) or on a child run (`reason` is `child_run`). | Close the open run with `close_run` and delete again, or delete from the root run. Nothing was deleted. |
| `InvalidTenant` | The tenant is not 1 to 128 characters of `A-Z a-z 0-9 . _ -`. | Fix the tenant. Nothing was written. |
| `TenantRunCap` | The tenant already holds as many unfinished runs as its cap allows. | Finish or close some runs, or raise the cap. Nothing was written. |
| `AgentMismatch` | The run used tools or MCP servers this agent does not have. | Resume with an agent that has every tool and server the run used. |
| `StoreUnavailable` | A store call failed three times. | Restore the store, then `resume`. |
| `StoreMisconfigured` | Postgres has `synchronous_commit` set to `off`, or a default isolation other than `read committed`. A `StoreUnavailable`, raised at once without retrying. | Fix the database settings (see [Postgres settings](stores.md#postgres-settings)). Nothing was written. |
| `StoreSchemaOutdated` | The store schema, the memory tables or the vector index are missing or out of date; `command` holds what to run. | Run `hawser-agents-migrate` (see [Migrate the store schema](stores.md#migrate-the-store-schema)). |
| `StoreSchemaNewer` | The store was migrated by a newer release. | Upgrade the SDK. |
| `MemoryExtensionMissing` | The Postgres `vector` extension is missing or older than 0.8.0; `command` holds what to run. | Have your database administrator run it (see [Memory](memory.md#set-up-postgresmemory)). |
| `MemoryDimensionMismatch` | A vector does not have the size of its namespace; `namespace`, `found` and `expected` say which. | Embed with the model the namespace was created with. Nothing was written. |
| `MemoryUnavailable` | The embedder or the memory adapter failed, or the call took longer than the memory's timeout. In a run, the model gets the error `memory_unavailable` instead. | Check the embedder and the database. |
| `MemoryIdExists` | A `MemoryPort` refuses a model's write because the id belongs to another run or to your code. The model gets the error `memory_id_exists`. | A custom adapter raises it for such a write. Nothing to do in your code. |
| `JournalError` | The journal is invalid or replay disagrees with it: the inputs or the journal entries changed, a release changed permission verdicts, tool or hand-off limits, child admission or workflow logic, a recorded decision is outside the limits the run started with, or the journal comes from a newer release. | Do not retry. Keep the journal for diagnosis. See [Upgrade the SDK](stores.md#upgrade-the-sdk). |
| `JournalIncompatible` | `resume`, `approve`, `deny` or `close_run` on an unfinished run with journal version 0, which no store of this release writes. Also any read of a run with an entry sealed in a journal encryption format newer than this release knows. A `JournalError`. | For version 0, start a new run; `get` still reads the old one. For a newer format, upgrade the SDK. |
| `JournalKeyMissing` | A run holds an entry sealed with a key that is not in the store's key list, or the store has no key and reads a sealed entry. The message names the run and entry. A `JournalError`. | Add the key to the list, on every instance. Nothing was written. See [Roll it out](stores.md#roll-it-out). |
| `JournalTampered` | An entry of a store with journal encryption is moved, edited, malformed, or plaintext where sealed entries are required. A `JournalError`. | Do not retry. Keep the database for diagnosis. See [Encrypt the journal](stores.md#encrypt-the-journal). |
| `CoreDefect` | The native core panicked or returned data the SDK cannot read. | Report a bug. The run stays in the store. |

## Invalid arguments

Arguments that are wrong in themselves are rejected when you construct the object or make the call, with the language's own errors rather than a `HawserAgentsError`:

- Python raises `ValueError` or `TypeError`: a non-positive `tool_timeout_s`, `max_in_flight` below 1, a `tenant_run_cap` below 1 or not an integer, an invalid MCP server name or URL, a `capture_content` that is not a bool, an unsupported tool annotation, a `fallback_scan_max_rows` below 1, a `list_runs` with an unknown `state`, a `limit` outside 1 to 1000 or an empty `after`, a `purge_runs` with a `closed_before` that has no timezone or a `batch_size` outside 1 to 1000, memory calls outside their size limits, an `allow_plaintext_rows` that is not a bool, and journal keys that are not a non-empty list or tuple of distinct `bytes` values of 32 bytes each (`TypeError` for the wrong type, `ValueError` for the rest). A store with `encryption` and no `cryptography` package raises `ImportError` that names the `encryption` extra.
- TypeScript throws `RangeError` or `TypeError`: a non-positive `toolTimeoutS` or `maxInFlight`, a timeout above 2147483 s, `encryption` passed to `InMemoryStore`, a `tenantRunCap` below 1 or not an integer, an invalid MCP server name or URL, a `captureContent` that is not a boolean, an invalid `actor`, a `fallbackScanMaxRows` below 1, a `listRuns` with an unknown `state`, a `limit` outside 1 to 1000 or an empty `after`, a `purgeRuns` with an invalid `closedBefore` date or a `batchSize` outside 1 to 1000, memory calls outside their size limits, an `allowPlaintextRows` that is not a boolean, and journal keys that are not a non-empty array of distinct `Uint8Array` values of 32 bytes each (`TypeError` for the wrong type, `RangeError` for the rest).
