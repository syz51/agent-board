# agent-board

[![CI](https://github.com/syz51/agent-board/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/syz51/agent-board/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A shared, durable work board for coding-agent threads, and the stateless pull-dispatch
orchestration that lets them work off a backlog across machines without someone watching.

Agent threads across runtimes and machines read and write one SQLite-backed board:

- each thread keeps its working state (its tasks and a handoff note) across context
  compaction and restarts;
- any thread, or you, can see where every board, run, host, and scheduled job stands
  without reading transcripts;
- threads get a bounded snapshot at session start, a short delta each turn, and alerts
  when a peer overlaps leased files or waiting work unblocks;
- agents add tasks as they find them, claim before working, and close tasks only with
  command/commit/PR evidence;
- on boards switched to autopilot, device daemons (`board watch`) pull ready work via
  `POST /v1/dispatch/claim` (launching short-lived workers, judges, and deterministic merge
  runners) and page you only for decisions or ephemeral secrets.

Status: pre-1.0. Design rationale is in [`docs/DESIGN.md`](docs/DESIGN.md), the `/v1` HTTP
contract in [`docs/API.md`](docs/API.md), and production deployment in
[`docs/DEPLOY.md`](docs/DEPLOY.md).

## 5-minute Quickstart (single machine)

No Tailscale, Docker, or multi-host fleet is required to try `agent-board` locally.

1. **Install `board`** from a [GitHub release](#install) or build from source (building
   `web/` first embeds the Web UI):

   ```sh
   (cd web && bun install --frozen-lockfile && bun run build)
   cargo install --path crates/board
   ```

2. **Start a local server** on loopback:

   ```sh
   mkdir -p ~/.local/share/agent-board-local
   cat > ~/.local/share/agent-board-local/server.toml <<'EOF'
   db = "/tmp/agent-board-quickstart.db"
   listen = "127.0.0.1:7377"
   users = ["you@example.com"]
   trust_identity_header = true
   EOF
   board serve --config ~/.local/share/agent-board-local/server.toml &
   curl -sf http://127.0.0.1:7377/healthz
   ```

3. **Create a device token and log in**:

   ```sh
   board admin device local-dev --user --db /tmp/agent-board-quickstart.db \
     | board login --server http://127.0.0.1:7377 --device local-dev
   ```

4. **Create a board and run a task lifecycle**:

   ```sh
   board board create demo --title "Demo" --goal "Try agent-board locally"
   board --agent script:quickstart --register add "Ship first task" --board demo --accept "true"
   board --agent script:quickstart claim demo-1
   board --agent script:quickstart done demo-1 --check "true" --exit 0
   board ls --board demo --status done
   ```

5. **Open the embedded Web UI**:
   - The browser UI authenticates via the `Tailscale-User-Login` header (never expose port
     `7377` outside loopback). On a tailnet, publish it with
     `tailscale serve --bg --https=443 http://127.0.0.1:7377`.
   - For a quick local-only browser check without Tailscale, front loopback with a header
     proxy (for example `caddy reverse-proxy --from 127.0.0.1:7380 --to 127.0.0.1:7377 --header-up Tailscale-User-Login:you@example.com`)
     and open `http://127.0.0.1:7380`, or preview the UI immediately against synthetic
     fixtures with `(cd web && bun install && bun run dev)` at `http://localhost:5173`.

## Web UI

`board serve` embeds a phone-friendly React operations UI (`web/dist/`) with live SSE
updates and strict CSP/untrusted-text framing covering **Home**, **Needs you** (asks and
Tailscale-only ephemeral **Secrets**), **Runs**, **Health**, **Schedules**, and **Agents**.

| Home — waiting asks, board tallies, autopilot toggles | Runs — unified managed & interactive ledger |
| --- | --- |
| ![Home view showing waiting asks and boards](docs/screenshots/home.png) | ![Runs view showing active managed and interactive runs](docs/screenshots/runs.png) |

![System Health view showing fleet nodes, capacity, and telemetry](docs/screenshots/health.png)

## Agent runtime compatibility

| Runtime / Harness | Interactive (`board mcp` + hooks) | Headless autopilot (`board watch`) | Notes |
| --- | --- | --- | --- |
| **Claude Code** | `board mcp` + `board install claude` | ACP / interactive host runner | Full hook suite (`SessionStart`, `PreToolUse`, `PostToolUse`, `Stop`, `PreCompact`) — **untested / community as-is** (see note below) |
| **Codex** | `board mcp` + `board install codex` | ACP / interactive host runner | Hook suite (`hooks.json`) + MCP config snippet |
| **Antigravity / ACP** | `board mcp` / `board mcp-http` | Native `[acp_runner]` (JSON-RPC over stdio) | Official unmodified ACP binaries; supports Linux `systemd-run` cgroup isolation and adaptive judge effort |
| **OpenCode** | `board mcp` + `opencode:*` identity | ACP / custom runner | First-class `Runtime::Opencode` and `opencode:<id>` agent source |
| **Interactive hosts** (Orca, Herdr, Pi, T3 Code) | Layer-3 `board host` (`[interactive_host]`) | Optional host runner + Layer-4 `board pr` watch reactor | Local or cross-device via `device_rpc`; surfaces asks or wakes sessions on CI/review/quota events |
| **Generic MCP / CLI / Scripts** | `board mcp`, `board mcp-http`, or `board --agent script:<name> --register` | Built-in `deterministic` runner | Remote Streamable HTTP + OAuth 2.1 (`mcp-http`); zero-LLM PR merges and housekeeping |

> **Note on Claude / Claude Code support:** Legacy `claude` hooks, `board install claude`, and `Runtime::Claude` compatibility remain in the codebase, but the maintainer does not use Claude and does not intend to test anything with Claude. External users and contributors may use or maintain Claude support as-is, as they see fit.

## How it fits together

One statically linked Rust binary, `board`:

| Command | Role |
| --- | --- |
| `board serve` | Server: single-writer SQLite WAL, `/v1` HTTP API, SSE event stream, embedded Web UI, Telegram notifier, ephemeral secret broker |
| `board mcp` | Stdio MCP server started by local agent runtimes |
| `board mcp-http` | Remote Streamable HTTP fleet-ops MCP + OAuth 2.1 / DCR gateway sidecar |
| `board hook <event>` | Hook handler for Claude Code (untested / community as-is) and Codex (snapshots, file-touch overlaps, pause/closing-step guards) |
| `board watch` | Device daemon: pull dispatch (`workers`, `judges`, `deterministic` merges), PR watch reactor, host telemetry & schedules, `device_rpc` |
| `board host <cmd>` | Layer-3-agnostic interactive host facade (`info`, `projects`, `sessions`, `launch`, `send`, `read`, `interrupt`), local or remote via `--device` |
| `board pr <cmd>` | Layer-4 PR watch reactor (`watch`, `unwatch`, `list`, `poll`, `notify`), waking interactive sessions on CI, reviews, conflicts, or merge |
| `board report-host` | Collect and report host resource/service/backup telemetry (`[telemetry]`) and scheduled jobs (`[schedules]`) |
| `board secrets` | List pending ephemeral secret requests (metadata only; values entered over Tailscale Web UI and delivered via `0600` files) |
| `board ...` | CLI for people and scripts (`--agent script:<name> --register`, `board approved` with scoped `--approver` tokens) |

### Key capabilities

- **3-plane fleet isolation:** separate nodes into `control`, `runner`, and `service_host`
  roles with hard/soft taints and capability `requires` predicates so untrusted agent runs
  never share kernels with server credentials or host services.
- **Scoped `--approver` tokens:** keep workstations on an `--approver` token in
  `BOARD_USER_HOME` (accepted only on the nine `*/approved*` routes) rather than a full
  `--user` token.
- **Remote and `local://` repositories:** works with standard `<host>/<owner>/<repo>`
  remotes as well as origin-less git repositories keyed as `local://<name>`.
- **Ephemeral secrets (`secrets-v1`):** `request_secret` prompts open a Tailscale-only Web
  UI card and link-only Telegram notice; values are delivered directly via `device_rpc` to
  `0600` files and zeroized immediately without touching SQLite or logs.

## Install

Each [release](https://github.com/syz51/agent-board/releases) ships static `board` archives
for Linux (`x86_64` and `aarch64`) and macOS (Apple silicon and Intel), with the web view
built in, and a `SHA256SUMS` file:

```sh
shasum -a 256 --check --ignore-missing SHA256SUMS
gh attestation verify board-<version>-<target>.tar.gz --repo syz51/agent-board   # optional
tar -xzf board-<version>-<target>.tar.gz   # then put board on your PATH
```

The server also ships as a distroless container image for `linux/amd64` and `linux/arm64`:

```sh
docker pull ghcr.io/syz51/agent-board:<version>
```

[`docs/DEPLOY.md`](docs/DEPLOY.md) covers multi-host Tailscale deployment, backups,
batched deploy trains, Linux cgroup runners, and `board mcp-http`; `board install` sets up
hooks and device services.

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
(cd web && bun install && bun run check)   # web view: type check, lint, tests, build
shellcheck deploy/*.sh
```

Build the web view (`cd web && bun run build`) before a release build of `board`, which
embeds `web/dist`.

## Contributing

Issues and pull requests are welcome; [`CONTRIBUTING.md`](CONTRIBUTING.md) explains how.
Report vulnerabilities privately, as [`SECURITY.md`](SECURITY.md) describes.

## License

[MIT](LICENSE)
