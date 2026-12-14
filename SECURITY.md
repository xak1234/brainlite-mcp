# Security

Use [the private reporting form on GitHub](https://github.com/xak1234/brainlite-mcp/security/advisories/new) to report a vulnerability. Keep security reports out of public issues.

Include the version or commit, what an attacker can do, and the steps to reproduce. You should get a reply within a week.

## Design notes for reviewers

- The API and panel bind to loopback. Exposing the API is expected to go through a TLS-terminating reverse proxy; the panel is meant to be reached through an SSH tunnel.
- Secrets live only in the mode-0600 environment file and token files. Tokens and client secrets are stored as hashes, and the owner password as an Argon2 hash.
- The embedding endpoint must be on a loopback or private address. brainlite makes no other outbound network calls.
- Every MCP call is scoped to the caller's read and write sources.
