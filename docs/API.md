# HTTP API `/v1` contracts

The authoritative wire types, routes, limits, and defaults live in `crates/board-proto/src/`, `crates/board-server/src/api.rs`, and `crates/board-server/src/config.rs` (guarded by `v1_contract.rs` and `tests::contract`). This document captures only the compatibility, trust, and governance protocols that code alone does not encode.

## `/v1` additive compatibility & rollout protocol

Clients (`board mcp`, `board watch`, web tabs) run for hours and upgrade independently from `board serve`, so `/v1` changes must be strictly additive:

1. **New endpoints and optional request fields** are always safe.
2. **New response fields** must be ignored by older clients and carry `#[serde(default)]` (and `skip_serializing_if` when optional) so newer clients still decode older servers.
3. **Open enums (`#[serde(other)] Unknown` in Rust; `oneOfOrUnknown` in `web/`):**
   - Older clients decode unrecognized wire variants as `unknown` without failing the read.
   - Write endpoints reject `Unknown` with `400 invalid` and an actionable `next` hint, except passive host telemetry fallbacks (`ServiceState::Unknown`, `BackupState::Unknown`) where collectors legitimately report an unrecognized OS state.
4. **Closed enums & closed `AgentId` sources:**
   - Never add a variant directly to a closed enum while older clients are running — they will fail to deserialize any response carrying it.
   - Two-release rollout required: (1) ship a release that opens the enum with `#[serde(other)] Unknown` (or adds the new `AgentId` source) and restart every `board mcp` / daemon client; (2) only then emit the new value from the server or new clients.

## Trust & identity boundaries

- `board serve` listens on loopback (`127.0.0.1:7377`) behind `tailscale serve`. `Tailscale-User-Login` (`trust_identity_header = true`) is safe ONLY because direct network access to the listener is blocked; never publish port `7377` directly.
- Device bearer tokens authenticate the device; `X-Board-Agent` is asserted by the device's local client within that device's trust boundary.
- A non-user device token may act only as agents registered on its own device (and as its own `dispatch:<device>`), or as an unregistered id (so the first device to register an id owns it). Naming an agent registered on another device — on any endpoint, including `POST /v1/agents` re-registration — is refused with `403 forbidden` naming that device.
- Moving a registered agent between devices (`POST /v1/agents` with a new `device`) requires user privileges: Tailscale browser sessions and device tokens created with `--user` (`is_user()`) are exempt from cross-device agent restrictions and may act for or move any agent.
- Limits: server-side device checks do not stop agents on the same device from borrowing each other's id (client/hook self-acting policies such as T3 thread boundaries enforce that locally), nor do they stop a stolen device token from registering new unregistered agent ids.

## Governance & anti-noise semantics

- **Approved changes (`*/approved` endpoints):** may be used ONLY when the user explicitly approved that specific setting and value on that specific board/ask/task. A general go-ahead, an older approval, or an approval for another board never qualifies.
- **Proposal `auto=true` guard:** non-user `PATCH /v1/tasks/{id}` flipping an unaccepted proposal (`is_unaccepted_proposal`, open or blocked) from `auto=false` to `auto=true` is refused when the caller is the proposer (`created_by`, `403 forbidden`) or when no `decision` note starting `verdict:` with `accept` (case-insensitive) by a non-proposer exists (`400 invalid_transition`). User sessions (`by_user`) and `POST /v1/tasks/{id}/approved-accept` (quoting explicit user approval) may promote without a verdict note.
- **Proposal accept-on-claim (`POST /v1/tasks/{id}/claim`):** passing `accept: true` with non-empty `verdict` text lets a non-proposer atomically write a `verdict: accept` decision note, set `auto=true`, and claim a pending proposal in one transaction (a refused claim leaves no note and no `auto` change). Proposer self-accept is refused (`403 forbidden`), missing or non-accept `verdict` (or `verdict` without `accept: true`) is refused (`400 invalid`), and non-pending tasks are refused (`400 invalid_transition`). Records one accept, so proposals requiring two judges must not use it; user-approved proposals in chat use `POST /v1/tasks/{id}/approved-accept`.
- **Claiming parked tasks (`POST /v1/tasks/{id}/claim`):** resumes a `review` or `blocked` task owned by the caller or by nobody (same `task_updated` event as `PATCH` `status: doing`, subject to blockers, `not_before`, `doing` limit, and proposal gates). A `blocked_reason` that the caller itself last set (latest `task_updated` event listing `blocked_reason`) clears on claim for both owned and unowned tasks when no open ask holds it; an open ask or a `blocked_reason` set by someone else (another agent or the user) is refused with `400 invalid_transition`.
- **Interactive vs. managed task recovery:** interactive user-directed sessions may take over `idle`/`ended` tasks; automated dispatch runs wait for staleness or explicit takeover rules.
- **Closed blockers never auto-unblock waiting tasks:** dropping a blocker requires an explicit human or agent decision to clear the dependency or drop the waiting task.
- **No-noise invariants:** `rank`-only updates preserve task `version`/`updated_at`; `said` turn endings are user-only and advisory; steady-state host health reports suppress SSE `host_health_updated` events; web reads never advance `updates/seen`.
- **Device heartbeat T3 list holds (`PUT /v1/devices/{name}/heartbeat`):** `t3_list_holds` is an additive optional array of `{ project, error }` entries. Omitting it (`null`/absent, as older daemons or non-T3 heartbeats do) leaves server hold spells untouched; sending `[]` ends active hold spells for that device; sending entries upserts ongoing spells while preserving `since` and `sent_at` across daemon and server restarts.
- **Error signals vs. operational races:** expected races (e.g. claim/version conflicts) are excluded from friction signal creation. For server-configurable text limits (`[defaults]` in `server.toml`), the server is the single source of truth: CLI and MCP send writes directly to the server so `[defaults]` overrides take effect without rebuilding clients, and server-side `record_errors` middleware records true safety-ceiling violations automatically. CLI pre-checks only fixed protocol-level limits (such as ask option length and query caps) and reports those refusals to `POST /v1/errors`.
- **Write safety ceilings vs. soft aims vs. read-side budgets:** internal write limits are generous safety ceilings (overridable via `[defaults]` where configurable), while external protocol limits (Telegram inline button options and ask message length) remain tight. Writes that succeed under the safety ceiling but exceed a soft-nudge threshold are stored losslessly with zero `api_errors` and append a single-line advisory hint only in CLI/MCP text output (never changing `/v1` JSON wire shapes). Bounded readers (`snapshot`, `telegram`, `prepack`, compact `task_show`) enforce their own read-side display/context budgets with `--detailed` pointers, while `--detailed` and `web/` render stored text losslessly.
- **Repo keys:** checkouts without an `origin` remote intentionally have no local-only repo key on `/v1`.
