# agent-board: design rationale

Authoritative types, endpoints, schemas, and defaults live in `crates/board-proto`, `crates/board-server`, `crates/board`, and `web/`. This document captures only the product principles, architectural trade-offs, and governance boundaries that code alone does not explain.

## Product goals

1. **Durable working state per thread:** survives compaction, stop, and restart; the thread's first step on resume is to load it.
2. **Visibility on demand:** any thread or the user can see where a board or thread stands without reading transcripts.
3. **Awareness without asking:** a bounded snapshot at session start, a short delta each turn, and mid-turn alerts only for relevant events.
4. **Light backlog, exclusive claims, advisory leases:** one claim wins; file leases warn peers before colliding; no sprints or estimates.
5. **Stateless pull autopilot:** device daemons pull work via `POST /v1/dispatch/claim`, launching short-lived workers/judges and asking the user only for decisions or actions.
6. **Private single-binary deployment:** one Rust binary (`board`), one SQLite WAL database, encrypted backups, Tailscale-only access.
7. **Nothing lost, everything traced:** see the Trail Rule below.

## The trail rule

A later investigation must be able to reconstruct what happened, when, why, and to which thread from durable records alone:

- **Record before you act:** any hold, refusal, stop, retry, give-back, or drop writes its record before taking effect. If a hook cannot write its record, fail open rather than silently blocking.
- **Include time, cause with numbers, subject, and actor:** record the rule and exact numbers (e.g. `"device has 4 of 4 runs"`), not just `"refused"`.
- **Keep the whole request:** never silently truncate or summarize a refused brief/prompt; spill oversized payloads to `$BOARD_HOME/state/` and name the file in the board record.
- **Durable store, not logs:** write to the board (note, event, or ask) or `$BOARD_HOME/state/` referenced by a board record. Logs rotate and are not records.
- **Never prune decision records:** only caches and superseded marks expire by age.
- **Once per cause:** a sustained hold records once when it begins, not on every poll.

## Scheduled alerts

The server's Telegram notifier runs periodic scheduled checks from durable SQLite state so restarts never drop or duplicate an alert: quiet tasks (`stuck_after_secs`), idle autopilot boards (`stalled_after_secs`), daily open-ask digests (`digest_at`), opted-in failing/overdue scheduled jobs (`schedule_alert_categories`), and sustained device T3 thread-listing holds (`t3_hold_after_secs`, default 15 minutes). Because an unlisted project stops all LLM dispatch on its device, a project that remains unlisted past `t3_hold_after_secs` sends one Telegram alert per hold spell naming the device, project, error, and fix (`start T3, or take this entry out of config.toml`). The spell ends only when the device reports T3 listing the project again (or removing it from `config.toml`), and sent alerts are recorded in SQLite so neither daemon nor server restarts send a second message.

## Pausing work

Pausing a board (`board pause <slug>`, setting `BoardStatus::Paused` and recording `paused_at`) stops both future work and already-running turns across two complementary layers:

- **Hooks (per-turn & heartbeat boundary):** snapshots report `held_by` and `held_since` (`boards.paused_at`) for any agent that coordinates the paused board, owns a `doing` task on it, or descends from one via T3 delegation. Hooks halt automatic T3 notifications before the model runs (recording the halted prompt in `$BOARD_HOME/state/halted-notifications.jsonl`), halt in-flight turns at `PostToolUse` / `PreInvocation` when `held_since > turn_seen_at`, and let an explicit user prompt started after the pause proceed after showing the `hold:` line. T3 scheduled-task threads are exempt.
- **Daemon-side interruption (`board watch`):** because hooks cannot fire inside a long-running tool call (such as a multi-minute shell command or polling loop), `board watch` also acts immediately when it observes a board enter `paused` via `board_updated` or `reconcile`:
  - **Active managed runs on this device:** cancels every active managed run for that board via `Runner::cancel` (`T3Runner::cancel` invokes `T3::interrupt` over local T3 `/mcp` or `t3 thread interrupt --json <thread>`; `AcpRunner::cancel` sends `session/cancel` and terminates its process group), writes Trail Rule records (`$BOARD_HOME/state/daemon-drops.jsonl` and `$BOARD_HOME/state/runner-cancels.jsonl`) before acting, transitions local and server run state to `cancelled`, releases `resource_ledger` units, enqueues transcript archival, and cleans up daemon worktrees.
  - **Held running T3 threads on this device:** finds local running `t3:` agents held by the paused board (coordinators, `doing` task owners, their delegated descendants, and legacy local workers/judges), skips scheduled-task threads and turns started at or after `paused_at` / `held_since` (respecting user turns started after the pause), writes Trail Rule records first, and interrupts each live busy thread via `T3::interrupt`.
  - **Once per pause:** interrupted run and thread ids are recorded per board in `daemon.db` (`pause_interrupts`) so each run or thread is interrupted at most once per pause spell and re-armed only after the board resumes (or `Board::paused_at` advances on a new pause).
- **Remaining limits:** daemon-side interruption only reaches runs and T3 threads on devices running `board watch`; standalone interactive Claude/Codex/opencode sessions outside T3 still stop at their next hook boundary (or via manual stop); and if T3 or a runner is unreachable or times out when the pause arrives, the failure is recorded in the trail and the run stays live until it finishes or the user intervenes rather than risking duplicate concurrent workers.

## Key architectural choices & rejected alternatives

- **Why Rust (+ TypeScript web view):** single ~27 MB static binary, ~2 ms hook startup (vs ~6 ms Bun), low VPS memory footprint; `web/` stays TypeScript/React embedded via `rust-embed`.
- **Why single-writer SQLite WAL:** rejected Turso Sync / CRDTs (Automerge, cr-sqlite), git-backed stores, and hosted DBs/Durable Objects because exclusive claims need linearizable single-writer semantics without sync conflict resolution; Postgres remains the documented escape hatch if scale ever demands it.
- **Why stateless pull dispatch replaced long-lived coordinator threads:** production profiling of coordinator threads showed 506 turns, 29 auto-compactions at 267K tokens, 173K median tokens/call, and 39% routine wakes. Stateless pull dispatch trades away cross-turn conversational memory for bounded context, deterministic housekeeping, and multi-device scaling.
- **Why 3-plane fleet isolation:** Control & Trust Plane (`control`), Elastic Runner Plane (`runner`), and Service Hosting Plane (`service_host`) never share kernels/taints so untrusted agent execution cannot reach server credentials or host services. Only official unmodified agent binaries are used (strict vendor ToS posture).
- **Why computed `ready` and `blockers_closed`:** stored booleans drift; dropped blockers never satisfy dependencies so blocked work cannot silently unblock without human or agent review.
- **Why FTS5 instead of embeddings:** predictable zero-cost context usage without vector infra.
- **Why tagged-line snapshots & untrusted-text framing:** 2026-11-07 9-cell benchmark (180 runs) showed 63% vs 37% compaction resume accuracy and ~35% token savings over JSON/YAML while keeping prompt prefixes cache-stable. Peer-written text is always framed and `<`/`>` escaped (`\u003c`/`\u003e`) to resist prompt injection.
- **Why `Stop` hooks never block & overlap alerts require prior file overlap:** T3 only unfolds a turn's final message; transcript study (76 alerts, 2 real overlaps) showed unguarded "peer on same branch" alerts were mostly noise.
- **Why empty worker worktrees are cleaned up only under fail-closed safety guards:** When a dispatched worker stops without completing its task (leaving it `open`, e.g. on a lease overlap, or ending without claiming it), keeping its unused worktree and local `task/<id>` branch forces every retry onto a timestamp-suffixed branch (`task/<id>-<UTC>`) and wastes disk space. Once the worker's thread is no longer running, the daemon removes the worktree (without `--force`) and deletes the local `task/*` branch only when no live thread uses the worktree, `git status --porcelain` is clean, and the branch tip has no commits ahead of `origin`'s default branch (or `origin` already holds its tip); otherwise both are preserved with a durable Trail Rule event (`$BOARD_HOME/state/worktree-events.jsonl`) and a board note stating why, and any removal error is recorded without halting reconcile.
- **Why write safety ceilings, soft brevity aims, and read-side budgets are decoupled:** Tight write caps conflated abuse/protocol protection with stylistic brevity and reader context budgets, causing routine refusals, wasted retry turns, and dropped evidence against the Trail Rule. The three layers are kept separate: (a) generous write safety ceilings for internal fields while external protocol caps (Telegram inline buttons and message limits) stay tight; (b) soft `"aim for"` brevity targets reinforced by non-blocking one-line advisory hints on CLI/MCP write output when a write runs above its soft-nudge threshold (accepted losslessly with zero `api_errors`); and (c) read-side context/layout budgets where bounded readers (snapshots, Telegram, prepack, compact `task_show`) truncate on read with `--detailed` pointers while `--detailed` and `web/` remain lossless.
- **Priority, feedback, and revisits philosophy:** severity and fix-order priority are separate (frequency alone never makes `p1`); recurring friction against intended behavior signals an interface/instruction defect rather than user error; revisits are explicit child tasks rather than hidden server timers so they stay visible in the backlog.

## Autonomous vs. human governance boundary

Agents may evolve scheduler weights, rules, and prompts autonomously via Proposals + offline replay + 14-day `Revisit:` tasks. Changes to human-facing projection UX, spending/quota ceilings, 3-plane taints, vendor ToS boundaries, or irreversible data retention require human approval (`ask_user`). Non-user `task_update` flips of an unaccepted proposal (`is_unaccepted_proposal`, open or blocked) from `auto=false` to `auto=true` are server-guarded to require a non-proposer `verdict:` accept decision note and forbid proposer self-accept, preventing agents from racing verdict judges or skipping the verdict trail while `by_user` and `approved-accept` handle direct human approval (server-counted multi-accept verdict records remain in `agent-board-154`). Claiming a parked (`review` or `blocked`) task owned by the caller or by nobody clears a `blocked_reason` the caller itself set once no open ask holds it, so agents that block an unowned user-decision task can claim and resume it after the ask closes without a manual reopen, while open asks and reasons set by another agent or the user still refuse claim.
