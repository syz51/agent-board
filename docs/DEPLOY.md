# Deploying and operating `agent-board`

Authoritative configuration templates, scripts, and CLI options live in `deploy/`, `Dockerfile`, `crates/board-server/src/config.rs`, and `board --help`. This runbook covers only the operational procedures, security boundaries, and recovery steps an operator needs.

## 1. Server host & Tailscale posture

- Run the server on one private host joined to your tailnet (`tailscale up --hostname=board-host --accept-dns=false` if preserving host DNS).
- Publish the loopback listener only over HTTPS on the tailnet:
  ```sh
  tailscale serve --bg --https=443 http://127.0.0.1:7377
  ```
- **Security invariant:** Never expose `127.0.0.1:7377` outside loopback while `trust_identity_header = true`, or any caller can forge `Tailscale-User-Login`.
- Bootstrap host directories owned by UID `10001:10001` (`0700` for `/var/lib/agent-board` and `/etc/agent-board`, `0600` for `secrets.env` containing `BOARD_TELEGRAM_TOKEN`), copy `deploy/server.example.toml` to `/etc/agent-board/server.toml`, and start `deploy/compose.yaml`.
- Pair Telegram notifications using @BotFather + `board admin telegram-pair` (`/start <code>` within 15 minutes). Four scheduled alerts (`stuck_after_secs`, `stalled_after_secs`, `harness_hold_after_secs` — legacy alias `t3_hold_after_secs` — and `digest_at`) are enabled by default in `ServerConfig`, and `schedule_alert_categories` (default `[]`, threshold `schedule_alert_consecutive = 2`) enables opt-in deduplicated alerts for repeated failing/overdue scheduled jobs.

## 2. Device onboarding & externally managed settings

- Provision a device token on the server (`board admin device <name> [--user | --approver]`), log in on the device (`board login --server https://board-host.your-tailnet.ts.net --device <name>`), and install runtime hooks + daemon (`board install claude --write` [untested / community as-is], `board install codex --write`, `board install launchd --write` or `systemd --write`).
- **User home for `board approved` (`~/.local/share/agent-board-user` / `BOARD_USER_HOME`):** on agent workstations, the user home read by `board approved` should hold a scoped `--approver` token (accepted only on the `*/approved*` routes) rather than a full `--user` token, so local agents cannot point `BOARD_HOME` at that home to run untraced user commands. Existing `--user` tokens continue to work for backward compatibility, and removing a full `--user` token from a device stays the owner's choice. To replace a full `--user` token in the user home with an `--approver` token:
  1. Provision a scoped approver device token as the user — either on the server host (`board admin device <device>-approver --approver`) or via `POST /v1/admin/devices` with `{"name": "<device>-approver", "approver": true}` using a `--user` token or Tailscale browser session.
  2. Replace the login in the device's user home (pipe the printed token on stdin):
     ```sh
     BOARD_HOME=~/.local/share/agent-board-user board login --server https://board-host.your-tailnet.ts.net --device <device>-approver
     ```
  3. Once verified (`board approved ...`), revoke the old `--user` device token via `DELETE /v1/admin/devices/<old-user-device>` if nothing else on that device requires full user privileges.
- **Harness & runtime setup:**
  - **Claude Code & Codex:** run `board install claude --write` or `board install codex --write` (and `board install launchd --write` or `systemd --write` for `board watch`). Note: `board install claude --write` merges `mcpServers.board` directly into `~/.claude.json`; when dotfiles manage your agent settings, run `--check` instead of `--write` and mirror the required entries in dotfiles. **Claude disclaimer:** the maintainer does not use Claude and does not intend to test anything with Claude; `claude` install/hook support and `Runtime::Claude` compatibility are kept as-is for external users and contributors to take as they see fit.
  - **Antigravity / headless ACP runners:** configure `[acp_runner]` in `$BOARD_HOME/config.toml` (`bin`, `args = ["acp"]`, `permission_policy = "allow"`, optional `model`/`options`) and set `runners = ["acp", "deterministic"]` (see `deploy/client.example.toml`).
  - **Interactive hosts (Orca, Herdr, Pi, T3 Code):** configure `[interactive_host]` in `$BOARD_HOME/config.toml` (`kind = "auto" | "orca" | "herdr" | "t3" | "none"`, plus optional `orca_bin`, `environment`, `agent`, and `auto_surface_ask_reasons`), and use `board host` / `board pr` locally or remotely via `--device`.
  - **OpenCode & generic MCP/CLI clients:** register `board mcp` (stdio) in the runtime's MCP config, or connect remote clients via `board mcp-http`; non-LLM scripts act with `board --agent script:<name> --register`.
- For interactive workstations, lower `runs_at_once` in `$BOARD_HOME/config.toml` to leave headroom, align `feedback_board` across devices, and isolate external MCP connectors (for example `ENABLE_CLAUDEAI_MCP_SERVERS=false` in runner `env`, if running Claude-based workers as-is) on autonomous workers.
- For optional cross-device ACP transcript readback (`board logs <run-id> --transcript [--entry N | --raw]`), enable `[archive]` in `$BOARD_HOME/config.toml` (disabled by default; see `deploy/client.example.toml`) with a `uri_prefix` and non-shell upload `command` / download `fetch_command` templates using `{file}`, `{uri}`, `{run_id}` (and `{board}` for upload `command`) placeholders (for example `aws s3 cp`, `rclone copyto`, or a local object-storage CLI) so completed runs upload verbatim JSONL with `transcript_sha256`.

## 3. Backups & disaster recovery

- Configure `deploy/restic.example.env` (dedicated least-privilege S3 bucket/key, mode `0600`) and enable `deploy/agent-board-backup.timer` (runs `deploy/backup.sh` via `board admin backup` every 15 minutes). Concurrent backup runs serialize via advisory locks (`<db>.backup.lock` and `<db>.host-backup.lock` around `VACUUM INTO`, plus `<backup-dir>/backup.sh.lock` across `backup.sh`'s full `VACUUM INTO` -> `restic` -> staging-cleanup lifecycle; default 300s wait via `--lock-timeout` / `BOARD_BACKUP_LOCK_WAIT`).
- Verify timers with `systemctl list-timers 'agent-board*'` and run a restore dry-run after initial setup and after upgrades.
- **Restore procedure:** stop the `board` container, restore `board.db` from restic, set ownership `10001:10001`, remove any stale `-wal`/`-shm` files, and restart the container.

## 4. Upgrades & macOS signing trade-offs

- **Batched deploy policy (`deploy_mode = manual`):** keep `agent-board` in manual deploy mode (`board board update agent-board --deploy-mode manual`) so routine merged PRs close on merge without spawning per-PR LLM deploy follow-up tasks, `after-merge` runs, or Goal review deploy proposals. Only file a separate deploy/follow-up task when a change explicitly requires a one-off live migration, manual config edit, or live post-deploy check.
- **Deterministic deploy train (`deploy/deploy-train.sh`):** run routine fleet rollouts on-demand (`deploy/deploy-train.sh --dry-run main` to preview pending commits; `deploy/deploy-train.sh main` to apply) or periodically via `deploy/agent-board-deploy-train.timer` (systemd) or macOS `launchd` (`deploy/install-deploy-train-launchd.sh` / `deploy/dev.agent-board.deploy-train.plist.example`) on a host holding `upgrade.conf`. The train first checks fleet revisions in plan mode (no-op with zero CI dispatches and zero LLM tokens when every reachable host is already current, or defers when `--min-commits` is not yet met), then executes a single `deploy/upgrade.sh --yes --ci --skip-unreachable main` covering all merged commits since the server's last deployed SHA, optionally verifies an external `--health-url` (`/healthz`), exits `75` on transient upgrade-lock contention without paging an LLM, and wakes an LLM **only** on deploy or health verification failure by filing (or appending a `finding` note to) one deduplicated `Deploy train failed` task on `agent-board` (`--requires deploy:upgrade-conf`, acting as `--agent script:deploy-train-<host> --register`). `agent-board`'s worker/judge deploy-train prompt rules live in per-board config (`prompts/boards/agent-board.toml`, overridable per board/repo via `[board_deploy_rules.<slug-or-repo>]` in `$BOARD_HOME/config.toml`) rather than generic shared prompts.
- **macOS `launchd` schedule (`dev.agent-board.deploy-train`):** on a macOS host holding `~/.config/agent-board/upgrade.conf`, render, validate (`plutil -lint`), and load the periodic LaunchAgent from a persistent `agent-board` checkout (not an ephemeral worktree):
  ```sh
  ./deploy/install-deploy-train-launchd.sh \
    --health-url https://board-host.your-tailnet.ts.net/healthz \
    --min-commits 0 \
    --load main
  ```
  This writes `~/Library/LaunchAgents/dev.agent-board.deploy-train.plist` (template: `deploy/dev.agent-board.deploy-train.plist.example`) with a 6-hour `StartInterval` (`21600`, configurable via `--interval`), `RunAtLoad=false`, `--record-noop` (so every scheduled tick writes a Trail Rule record to `$BOARD_HOME/state/deploy-train.jsonl`), `SoftResourceLimits.NumberOfFiles=8192` (for local `cargo` builds), `PATH` covering `~/.cargo/bin`, `~/.local/bin`, `/opt/homebrew/bin`, and system directories, output in `$BOARD_HOME/deploy-train.log`, and a POSIX `/bin/sh` exit-code wrapper matching systemd's `SuccessExitStatus=0 3 75` (so offline-host skips and transient upgrade-lock deferrals stay recorded in `deploy-train.jsonl` without tripping `launchd` schedule alerts). Omit `--load` to print the plist to stdout (`--write` writes without loading). Verify with `launchctl list dev.agent-board.deploy-train`, trigger an immediate tick with `launchctl kickstart gui/$(id -u)/dev.agent-board.deploy-train`, or unload with `./deploy/install-deploy-train-launchd.sh --unload`.
- **Trail Rule & deploy evidence:** every applied, skipped-unreachable (`exit 3`), deferred (`--min-commits` / lock contention), or failed deploy-train run appends a durable JSONL record to `$BOARD_HOME/state/deploy-train.jsonl` (UTC timestamps, actor, status, `from_sha` -> `to_sha`, pending commits since last deployed SHA, exit code, skipped hosts + catch-up command, health result, failure task ID, and output tail), complementing `$BOARD_HOME/state/self-restart-drains.jsonl` and server `pre-upgrade-*.db` backups.
- **Underlying upgrade mechanics (`deploy/upgrade.sh`):** copy [`deploy/upgrade.conf.example`](../deploy/upgrade.conf.example) to `~/.config/agent-board/upgrade.conf` and fill in your server and device SSH targets. `deploy/upgrade.sh main` prints a dry-run plan and `deploy/upgrade.sh --yes --ci main` dispatches `ci.yml` on `main`, builds/attests the GHCR image, and deploys its exact `head_sha` before taking the server upgrade lock. `deploy/upgrade.sh` upgrades the server (including `board-mcp` when `--profile mcp-http` is active, auto-loading `/etc/agent-board/compose.override.yaml` and `compose.*.yaml` via `BOARD_COMPOSE_OVERRIDE_DIR`) and every device listed in `upgrade.conf` (`install=cargo` or `install=image` with direct digest pull, optional `mirror=HOST[,HOST...]` / `pull=auto|yes|no`, bounded by `BOARD_DOCKER_PULL_TIMEOUT_SECS`, with resumable chunked SSH fallback via `BOARD_UPLOAD_CHUNK_BYTES` / `BOARD_UPLOAD_RETRIES`), verifying GitHub provenance attestations, refreshing the server upgrade lock per host step (30m idle stale threshold), taking a serialized `pre-upgrade-*.db` backup, and rolling back on failure.
- **Graceful `board watch` drain:** before restarting `board watch` on a device, `upgrade-steps.sh` requests bounded ACP drain over the same-user `$BOARD_HOME/run/hook.sock` (`POST/GET /relay/drain`, bounded by `BOARD_WATCH_DRAIN_SECS`, default `300`, range `0..=600`; `0` skips drain; older daemons without `/relay/drain` fall back immediately) so new pull claims pause while in-flight ACP runs finish, writing Trail Rule records to `$BOARD_HOME/state/self-restart-drains.jsonl`.
- **Schema rollback warning:** if an upgrade applied a new SQLite migration, rolling back the binary requires restoring the matching `pre-upgrade-*.db` backup rather than running an older binary against a newer schema.
- **SSH prerequisites:** pre-populate `known_hosts`, use key-only auth (`BatchMode=yes`), and target `root` for the server host.
- **macOS TCC & code signing:** `upgrade-steps.sh` builds to a temp root, stages and signs the `board` binary on a fresh inode using a local signing keychain, atomically replaces `bin/board`, and reloads the LaunchAgent via `launchctl bootout`/`bootstrap` so macOS preserves Files & Folders permissions and avoids Apple Silicon AMFI/LWCR (`cdhash` pin) kills. Approve the first signed build once in *System Settings -> Privacy & Security -> Files and Folders*. Note the same-user key exposure trade-off; operators who prefer ad-hoc signing can opt out by removing the signing keychain.

## 5. Multi-machine 3-plane fleet isolation & Linux runners

- Separate nodes into three planes via `board admin device-update <name> --role <control|runner|service_host> --taint ...` (or `board approved device-update <name> ... --said "<words>"` when an interactive agent applies an approved change via `BOARD_USER_HOME`):
  - `control` (server / `mcp-http` gateway): tainted `role=control:no_schedule`.
  - `runner` (Mac workstations & Linux headless runners): pulls tasks via `POST /v1/dispatch/claim`.
  - `service_host` (production infra hosts): tainted `role=service_host:no_schedule`.
- Use soft taints (e.g. `weight=heavy:prefer_no_schedule`) to bias spillover without hard-blocking, and use hard `requires` predicates (e.g. `custody:vps-operator`) for machine-local credentials or privileges.
- Note on runner routing: single-shot judges (`review`, `verdict`, `triage`, `goal`, `curate`) prefer `"acp"` when available; `worker` follows the device's `runners` order.
- **Linux headless runners (`[acp_runner]`):** enable user lingering (`loginctl enable-linger <user>`), delegate cgroup v2 controllers (`user@.service.d/delegate.conf` with `Delegate=cpu cpuset io memory pids`), create `agent-board-runs.slice`, and prefer `permission_policy = "allow"` over `--dangerously-skip-permissions` so every permission decision is recorded per the Trail Rule.

## 6. Remote Streamable HTTP MCP gateway (`board mcp-http`)

- Run the `mcp-http` sidecar profile in `deploy/compose.yaml` bound to `127.0.0.1:7378`, configured with `deploy/mcp-http.example.toml` (`board_server = "http://127.0.0.1:7377"`, no `/v1` suffix) and `0600` `mcp-secrets.env`.
- Provision a dedicated `--user` device token and immediately mark it control-plane only:
  ```sh
  board admin device mcp-http --user
  board admin device-update mcp-http --role control --taint role=control:no_schedule
  ```
- **Reverse-proxy security boundary:** publish ONLY the 7 OAuth/MCP/healthz routes exposed by `crates/board/src/mcp_http/mod.rs`, strip any inbound `Tailscale-User-Login` header, return `404` for every other path, and never expose port `7377` publicly.
- **DCR abuse & storage bounds (`POST /oauth/register`):** enforces per-IP and global sliding-window rate limits (honoring `CF-Connecting-IP` only from loopback reverse proxies; `429 temporarily_unavailable` when exceeded), automatically prunes stale unused registrations without touching active-token or static clients, and enforces a hard `oauth_clients` row cap (`503 temporarily_unavailable` when full) so unauthenticated registrations cannot fill the shared `/var/lib/agent-board` volume.
