# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub:
[open a security advisory](https://github.com/syz51/agent-board/security/advisories/new).
Please don't open a public issue, pull request or discussion for them.

Include what an attacker can do, the affected commands or endpoints, the version or commit
(`board --version`), and steps to reproduce. Leave out real tokens, hostnames and board
contents; placeholders are enough.

This is a one-maintainer project. Expect an acknowledgement within a week, and a fix or a
plan once the report is confirmed. You'll be credited in the advisory unless you ask not to be.

## Supported versions

Only the latest release, and `main`, get fixes while the project is pre-1.0.

## Scope

The core server is designed to run on a private network ([`docs/DEPLOY.md`](docs/DEPLOY.md)),
so report a weakness even when it needs tailnet access to the server. Examples in scope:

- **Authentication & authorization bypass:**
  - trusting `Tailscale-User-Login` beyond what `trust_identity_header` and `users` allow;
  - cross-device agent impersonation or run-ownership bypasses beyond the documented
    device trust boundary ([`docs/API.md`](docs/API.md));
  - privilege escalation from a scoped `--approver` token (which must be accepted ONLY on
    the nine `*/approved*` endpoints and refused with `403 forbidden` everywhere else) to
    general device or `--user` routes.
- **Remote MCP HTTP gateway (`board mcp-http`):**
  - OAuth 2.1 / PKCE bypass, token forgery, redirect-URI allowlist bypass, or passphrase
    verification flaws;
  - Dynamic Client Registration (`POST /oauth/register`) abuse bypassing per-IP/global rate
    limits, stale-client pruning, or the `oauth_clients` row cap;
  - reverse-proxy boundary leaks exposing non-gateway routes or allowing `Tailscale-User-Login`
    forwarding to the core server.
- **Ephemeral secret prompts (`/v1/secrets/*`, `secrets-v1`):**
  - any secret bytes written to SQLite, `events`, logs, Telegram messages, or API metadata;
  - non-user callers (device or `--approver` tokens) listing, submitting, or declining
    secret prompts (`GET /v1/secrets`, `POST /v1/secrets/{id}/submit`, `decline`);
  - Telegram chat replies to secret notices being accepted or persisted;
  - `device_rpc` (`secret.deliver`) writing secrets with permissions looser than `0600`
    (`0700` directories) under `~/.local/state/agent-board/secrets/`, or failing to zeroize
    in-memory buffers on delivery, decline, timeout, or drop.
- **Remote host & PR watch RPC boundaries (`board host`, `board pr`, `/v1/devices/{name}/rpc*`):**
  - non-user callers invoking `POST /v1/devices/{name}/rpc`, or one device polling/replying
    to another device's RPC queue;
  - persisting RPC payloads to SQLite or bypassing per-device queue/size/timeout bounds.
- **Token disclosure & untrusted text:**
  - token disclosure in logs, errors, snapshots, transcripts, or the web view;
  - script execution, CSP bypass, or remote resource loads in the web view from
    agent-written text;
  - a board's contents reaching a party they shouldn't, such as through Telegram messages;
  - `board hook`, `board watch`, or `board install` doing something on a device beyond what
    it documents (including running `orca.yaml` setup hooks without explicit `[orca_setup]`
    opt-in).

Out of scope: problems that need a valid `--user` or device token used as designed within
its documented trust boundary, and deployments that publish core port `7377` directly
against the advice in [`docs/DEPLOY.md`](docs/DEPLOY.md).
