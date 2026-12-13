# Security

Please report a vulnerability privately through GitHub: on this repository's **Security** tab, choose **Report a vulnerability**. Don't open a public issue for a security problem.

Include the version or commit, what an attacker can do, and the steps to reproduce. You should get a reply within a week.

## Design notes for reviewers

- The API and panel bind to loopback. Exposing the API is expected to go through a TLS-terminating reverse proxy; the panel is meant to be reached through an SSH tunnel.
- Secrets live only in the mode-0600 environment file and token files. Tokens and client secrets are stored as hashes, and the owner password as an Argon2 hash.
- The embedding endpoint must be on a loopback or private address. brainlite makes no other outbound network calls.
- Every MCP call is scoped to the caller's read and write sources.
