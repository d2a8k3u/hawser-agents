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

`secrets` maps a name to a value. Each occurrence of the value becomes `[REDACTED:name]` in the input, the instructions, tool descriptions, tool results and errors, approval reasons, actors and the model's replies, including streamed text and tool-call arguments. The API keys the SDK resolves for the providers and the bearer tokens of MCP servers are registered automatically as `providers.NAME.api_key` and `mcp.SERVER.bearer`.

These encoded forms of a value are replaced too:

- base64 and URL-safe base64, with or without padding, also inside a longer base64 string such as a `Basic` authorization header. Inside a longer string, up to 4 bits of the secret stay in the character at each end.
- Hex in lower or upper case.
- Percent-encoding with uppercase hex that leaves only letters, digits and `-._~` unencoded, or those and `!*'()`, as `encodeURIComponent` does.
- JSON string escapes. In tool-call arguments, a value holding `"`, `\` or a control character is also replaced when only some of those characters are escaped.

A value that holds `\/` or a `\uXXXX` sequence more than once is replaced only when all of them are written the same way.

Tool-call arguments may show `[REDACTED:]` without a name: streamed ones, and journaled ones that are not valid JSON. A run holds the forms in memory: up to 45 times the length of a secret plus 2 KB for each secret, and up to 32 KB for each run on top. A plain ASCII key takes about 9 times its length. Redaction applies when an entry is written and does not rewrite stored entries.

A name is 1 to 64 characters of `A-Za-z0-9_-`. A value is 8 to 8,192 bytes, and a run can register at most 128 values, counting the provider keys and bearer tokens. A value outside these bounds fails the start with a `StartError` that names the source and never shows the value, so leave out dummy keys, for example for a local model on loopback.

## Redact tool output

`redact` on a tool marks fields of its output by JSON Pointer; `*` matches every element of an array. The value at a marked path is replaced by `[REDACTED:POINTER]`, whatever its type, before the model sees it. A string output is parsed as JSON first. A marked path that does not exist is ignored. MCP tools take the same setting per tool (see [MCP tools](mcp.md#mcp-tools)).

When a marked path cannot be redacted, because the output is not JSON or the value on the path is not an object or an array, the run stops with reason `redaction_failed`. The output is not journaled, the tool is not run again, and the run's slot is freed. The tool itself ran once, so its effects have happened. The SDK emits `redaction_failed` with the tool name and the pointer.

## Model reasoning

Each model reply is journaled once with its reasoning (thinking and encrypted reasoning blocks). The journal keeps it because Anthropic needs every thinking block of a tool-loop turn sent back unchanged, and rejects the request with a 400 if one is dropped or altered ([Anthropic: thinking with tool use](https://platform.claude.com/docs/en/build-with-claude/thinking/reference/tool-use)). Only the reasoning of the reply that ends a run is never sent again, and it stays in the journal.

OpenAI models on the [Responses API](providers.md#choose-a-model) return reasoning items with `encrypted_content`. The SDK journals them with the reply and sends them back only to the model that wrote them.

[History trimming](agents.md#history-trimming) removes reasoning from the requests it builds, not from the journal. Registered secrets are redacted from reasoning like from any journaled text, which can make the provider reject the altered block (see below).

## What redaction does not cover

- Anything you did not register or mark stays in plaintext, in the store and in the model request.
- Encodings other than the [listed forms](#secrets) are not detected. Among them are base64 wrapped into lines (as coreutils `base64` and Python `base64.encodebytes` write long values), an encoding of an encoding, a hash and a value split across fields.
- Percent-encoding with lowercase hex, with `+` for a space, or that leaves other characters unencoded, such as `/` with Python's `urllib.parse.quote`, is not detected.
- JSON escapes written as uppercase `\u00E9`, as `\u003c` or as `\/` are detected only in streamed tool-call arguments.
- Opaque model reasoning that contains a registered secret is redacted too, so the provider may reject the altered block. The run then suspends with `provider_rejected`.
- Text and tool-call arguments streamed to you can be held back briefly while its end could still be the start of a registered secret.

## Encryption at rest

If you lose every key that sealed a row, you lose the runs in those rows. The SDK cannot recover them. Set up journal encryption on `SQLiteStore` or `PostgresStore` as described in [Encrypt the journal](stores.md#encrypt-the-journal), and keep the keys safe and backed up apart from the database.

Entries written with a key are sealed before they reach the database. The database files, dumps, backups, replicas, the SQLite `-wal` file and the Postgres WAL hold only ciphertext of every entry: the input, the instructions, model replies with their reasoning, tool arguments and results, denial reasons and the output. While `allow_plaintext_rows` (`allowPlaintextRows`) is off, moving or editing a sealed entry raises `JournalTampered` when the run is read. While it is on, see [Existing plaintext rows](stores.md#existing-plaintext-rows).

Each sealed entry is bound to its tenant, run id and position. The first entry of a run is also bound to the run's journal version and parent link, and the last entry of a closed run is sealed as final. So reading a run raises `JournalTampered` when its parent link or journal version was changed, when its closed flag and its last entry disagree, or when an entry follows the final one. A stored entry or parent run id that is no longer text raises `JournalError` itself, not `JournalTampered`, so catch `JournalError` to cover both.

What it does not protect:

- Ids, tenants, timestamps, the number of entries of a run and the size of each entry. These are stored in the clear.
- Memory. `PostgresMemory` tables are not encrypted (see [Memory](memory.md)).
- Spans with `capture_content` on, and your logs (see [Observability](observability.md)).
- The memory of the process that runs the agent.
- Rows written before you set a key. They stay plaintext until you purge those runs, also in older backups, in Postgres WAL archives and, until `VACUUM` removes them, in dead tuples. Nothing is bound to them, so a run whose first entry is plaintext has no check on its parent link or journal version.
- Replay. Someone who can write to your database can put back sealed entries copied from a deleted run that you re-created with the same tenant and run id, or copied from another database that uses the same key, and they open as valid.
- Rollback. They can also roll a whole run back to a backup, drop the last entries of an open run together with the run's counter, or remove the closing entry of a closed run together with its closed flag.
- The run's epoch, the number that decides which process may write to the run.

Without a key, none of these bindings exist and nothing is checked.

A run holds at most 2^30 (1073741824) sealed entries. A write past that raises `JournalSealCap`, writes nothing and is not retried. The run stays open at its last entry and keeps its slot under the tenant's run cap, so start a new run. A run that you delete and create again with the same id uses the same run key. The cap counts the entries of each of these runs from zero, so their entries add up on that key.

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
