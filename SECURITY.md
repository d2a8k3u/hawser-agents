# Security

## Report a vulnerability

Report it privately through GitHub: open the repository's Security tab and choose "Report a vulnerability", or go to <https://github.com/d2a8k3u/hawser-agents/security/advisories/new>. Do not open a public issue.

Include the SDK and version, what an attacker controls, what they gain, and the steps or a script that shows it.

Only the latest release gets security fixes.

## What the SDK does not protect

Some behaviour is by design and documented. A report that one of these allows an attack is still welcome when the docs do not make the risk clear:

- The journal holds inputs, model replies and tool data in plaintext unless you configure journal encryption. Anyone who can read the store can read it. See [Encrypt the journal](docs/stores.md#encrypt-the-journal) and [Journal contents and redaction](docs/journal.md).
- Redaction removes registered secrets and marked fields only, by their literal value.
- The SDK authenticates no one. The tenant and approvals are trusted as your code passes them. See [Tenancy](docs/mcp.md#tenancy) and [Resume and approve runs](docs/stores.md#resume-and-approve-runs).
- `McpStdio` runs a command on your machine. It must come from configuration you control. See [Stdio servers](docs/mcp.md#stdio-servers).
- A tool can run more than once after a crash. See [Tools run at least once](docs/agents.md#tools-run-at-least-once).
