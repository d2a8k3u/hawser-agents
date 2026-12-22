# Journal contents and redaction

The journal is the store. It holds your input, the instructions, every model reply, every tool call with its arguments and every tool result or error, in whatever database you configured. By default that is plaintext, and anyone who can read the store can read all of it. Restrict access to the store, and encrypt the journal with [journal encryption](#encryption-at-rest) if the database, its backups or its replicas are not as protected as the data in them.

Spans and logs carry no prompts or tool data unless you turn on `capture_content` (see [Observability](observability.md)).

Registered secrets and marked fields are removed before anything is journaled, logged, traced or sent to the model.

```python
import os

from hawser_agents import Agent, tool


@tool(redact=("/ssn", "/cards/*/number"))
def lookup_customer(customer: str) -> dict[str, object]:
    """Look up a customer."""
    return {
        "name": customer,
        "ssn": "000-12-3456",
        "cards": [{"number": "4111111111111111", "brand": "visa"}],
    }


agent = Agent(
    "Support Agent",
    "gpt-5.5",
    tools=[lookup_customer],
    secrets={"crm_token": os.environ["CRM_TOKEN"]},
)
```

```ts
import { Agent, tool } from "hawser-agents";

const lookupCustomer = tool({
  name: "lookup_customer",
  description: "Look up a customer",
  redact: ["/ssn", "/cards/*/number"],
  execute: async ({ customer }) => ({
    name: String(customer),
    ssn: "000-12-3456",
    cards: [{ number: "4111111111111111", brand: "visa" }],
  }),
});

const agent = new Agent({
  name: "Support Agent",
  model: "gpt-5.5",
  tools: [lookupCustomer],
  secrets: { crm_token: process.env.CRM_TOKEN ?? "" },
});
```

## Secrets

`secrets` maps a name to a value. Each occurrence of the value becomes `[REDACTED:name]` in the input, the instructions, tool descriptions, tool results and errors, approval reasons, actors and the model's replies, including streamed text. The API keys the SDK resolves for the providers and the bearer tokens of MCP servers are registered automatically as `providers.NAME.api_key` and `mcp.SERVER.bearer`.

A name is 1 to 64 characters of `A-Za-z0-9_-`. A value is 8 to 8,192 bytes, and a run can register at most 128 values, counting the provider keys and bearer tokens. A value outside these bounds fails the start with a `StartError` that names the source and never shows the value, so leave out dummy keys, for example for a local model on loopback.

## Redact tool output

`redact` on a tool marks fields of its output by JSON Pointer; `*` matches every element of an array. The value at a marked path is replaced by `[REDACTED:POINTER]`, whatever its type, before the model sees it. A string output is parsed as JSON first. A marked path that does not exist is ignored. MCP tools take the same setting per tool (see [MCP tools](mcp.md#mcp-tools)).

When a marked path cannot be redacted, because the output is not JSON or the value on the path is not an object or an array, the run stops with reason `redaction_failed`. The output is not journaled, the tool is not run again, and the run's slot is freed. The tool itself ran once, so its effects have happened. The SDK emits `redaction_failed` with the tool name and the pointer.

## Model reasoning

Each model reply is journaled once with its reasoning (thinking and encrypted reasoning blocks). The journal keeps it because Anthropic needs every thinking block of a tool-loop turn sent back unchanged, and rejects the request with a 400 if one is dropped or altered ([Anthropic: thinking with tool use](https://platform.claude.com/docs/en/build-with-claude/thinking/reference/tool-use)). Only the reasoning of the reply that ends a run is never sent again, and it stays in the journal.

[History trimming](agents.md#history-trimming) removes reasoning from the requests it builds, not from the journal. Registered secrets are redacted from reasoning like from any journaled text, which can make the provider reject the altered block (see below).

## What redaction does not cover

- Anything you did not register or mark stays in plaintext, in the store and in the model request.
- Only the literal value is matched. Derived forms such as base64, URL encoding, a hash or a value split across fields are not detected.
- Opaque model reasoning that contains a registered secret is redacted too, so the provider may reject the altered block. The run then suspends with `provider_rejected`.
- Text streamed to you can be held back briefly while its end could still be the start of a registered secret.

## Encryption at rest

If you lose every key that sealed a row, you lose the runs in those rows. The SDK cannot recover them. Set up journal encryption on `SQLiteStore` or `PostgresStore` as described in [Encrypt the journal](stores.md#encrypt-the-journal), and keep the keys safe and backed up apart from the database.

Entries written with a key are sealed before they reach the database. The database files, dumps, backups, replicas, the SQLite `-wal` file and the Postgres WAL hold only ciphertext of every entry: the input, the instructions, model replies with their reasoning, tool arguments and results, denial reasons and the output. While `allow_plaintext_rows` (`allowPlaintextRows`) is off, moving or editing a sealed entry raises `JournalTampered` when the run is read. While it is on, see [Existing plaintext rows](stores.md#existing-plaintext-rows).

What it does not protect:

- Ids, tenants, timestamps, the number of entries of a run and the size of each entry. These are stored in the clear.
- Memory. `PostgresMemory` tables are not encrypted (see [Memory](memory.md)).
- Spans with `capture_content` on, and your logs (see [Observability](observability.md)).
- The memory of the process that runs the agent.
- Rows written before you set a key. They stay plaintext until you purge those runs, also in older backups, in Postgres WAL archives and, until `VACUUM` removes them, in dead tuples.
- Replay. Someone who can write to your database can put back sealed entries copied from a deleted run that you re-created with the same tenant and run id, or copied from another database that uses the same key, and they open as valid. They can also roll a whole run back to a backup, or drop its last entries together with the run's counter.
- The run record. A sealed entry is bound to its tenant, run id and position, but the run's parent link, closed state and epoch are not authenticated. Someone who can write to your database can change them, for example re-parent a run so that the approval lookup treats it as a descendant of another run.

### Rotate keys

The first key of the list seals new entries and every key in it opens entries. Rotate in two deploys. First deploy `opens_new_key` (`opensNewKey`), the old key then the new one, to every instance, so that all of them can open what the new key will seal. When every instance runs it, deploy `seals_new_key` (`sealsNewKey`), which puts the new key first:

```python
import os

from hawser_agents import JournalEncryption, SQLiteStore

old_key = bytes.fromhex(os.environ["JOURNAL_KEY_OLD"])
new_key = bytes.fromhex(os.environ["JOURNAL_KEY_NEW"])
opens_new_key = JournalEncryption([old_key, new_key])
seals_new_key = JournalEncryption([new_key, old_key])
store = SQLiteStore("agent.db", encryption=seals_new_key)
```

```ts
import { SqliteStore, type JournalEncryption } from "hawser-agents";

const oldKey = Buffer.from(process.env.JOURNAL_KEY_OLD ?? "", "hex");
const newKey = Buffer.from(process.env.JOURNAL_KEY_NEW ?? "", "hex");
const opensNewKey: JournalEncryption = { keys: [oldKey, newKey] };
const sealsNewKey: JournalEncryption = { keys: [newKey, oldKey] };
const store = new SqliteStore("agent.db", { encryption: sealsNewKey });
```

Entries are never sealed again, so each stays under the key that wrote it. Drop the old key only after every run it sealed is purged with `purge_runs` (`purgeRuns`, see [List, delete and purge runs](stores.md#list-delete-and-purge-runs)). A run that continues after the rotation holds entries under both keys until then.
