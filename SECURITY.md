# Security

## Report a vulnerability

Report it privately through GitHub: open the repository's Security tab and choose "Report a vulnerability", or go to <https://github.com/d2a8k3u/hawser-agents/security/advisories/new>. Do not open a public issue.

Include the SDK and version, what an attacker controls, what they gain, and the steps or a script that shows it.

Only the latest release gets security fixes.

## What the SDK does not protect

Some behaviour is by design and documented. A report that one of these allows an attack is still welcome when the docs do not make the risk clear:

- The journal holds inputs, model replies and tool data in plaintext unless you configure journal encryption. Anyone who can read the store can read it. See [Encrypt the journal](docs/stores.md#encrypt-the-journal) and [Journal contents and redaction](docs/journal.md).
- Redaction removes registered secrets and marked fields only. A secret is matched as written and in a fixed set of base64, hex, percent and JSON forms; other encodings are not detected. See [What redaction does not cover](docs/journal.md#what-redaction-does-not-cover).
- The SDK authenticates no one. The tenant and `actor` are trusted as your code passes them. Without an approval authorizer, anyone who can reach the store can approve, and an authorizer does not stop someone with direct access to the store. See [Tenancy](docs/mcp.md#tenancy) and [Who may approve](docs/stores.md#who-may-approve).
- `McpStdio` runs a command on your machine. It must come from configuration you control. See [Stdio servers](docs/mcp.md#stdio-servers).
- A tool can run more than once after a crash unless you mark it `at_most_once` (`atMostOnce`), and then its effect can be lost instead. See [Tools run at least once](docs/agents.md#tools-run-at-least-once) and [Run a tool at most once](docs/agents.md#run-a-tool-at-most-once).
