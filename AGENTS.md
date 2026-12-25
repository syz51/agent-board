# Working in agent-board

Automated checks (`cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `(cd web && bun run check)`, `shellcheck deploy/*.sh`) enforce formatting, injectable clocks (`clippy.toml`), crate boundaries, workspace dependency placement, `/v1` enum/fixture contracts, `CLIENT_ERROR_ROUTES` parity, and public-repo secret hygiene. Daemon-managed worktrees pre-install git-ignored Bun dependencies automatically on creation. In other fresh worktrees without `web/node_modules` (e.g. T3-managed or manual `git worktree add`), use `web/package.json` scripts (`bun run test`, `bun run test -- <file>`, `bun run check`), which run `scripts/ensure-deps.ts` automatically (`bun install --frozen-lockfile` when `web/node_modules/.bin/vp` is missing or stale against `web/bun.lock`), rather than calling `bun --bun vp ...` directly before running `bun scripts/ensure-deps.ts` or `bun install --frozen-lockfile`.

## Domain rules (not caught by linters alone)

- **Additive `/v1` wire compatibility (`docs/API.md`):** `crates/board-proto` is the wire contract shared by all crates and `web/`. Keep `/v1` strictly additive: new struct fields take `#[serde(default)]` (and `skip_serializing_if` when optional), new extensible enums carry `#[serde(other)] Unknown`, write endpoints reject `Unknown` with `400 invalid` and an actionable `next` hint, and closed enums only gain new variants after an open-enum release has rolled out to every client.
- **The trail rule (`docs/DESIGN.md`):** The board never loses information. Code that holds, refuses, stops, retries, gives back, or drops work writes a durable record first — timestamp, cause with its numbers, acting agent/thread, and the whole of what was asked for — on the board (a note, an event, or an ask) or in a file under `$BOARD_HOME/state/` named by a board record. A log line alone is not a record. Add the record and its test in the same change.
- **Boundary validation & actionable errors:** Validate untrusted input at the API boundary and pass typed values inward. Every `ApiError.next` tells the caller what to do next.
- **Docs:** `docs/DESIGN.md` (architecture rationale & Trail Rule), `docs/API.md` (`/v1` rollout & trust contracts), `docs/DEPLOY.md` (operator runbook), `web/DESIGN-NOTE.md` & `web/README.md` (web UI taste & CSP/untrusted-text posture). Do not duplicate code/type listings in prose.

## Merging

- `main` accepts changes only through a PR whose `rust`, `web`, and `docker` checks pass, with every review thread resolved. `strict_required_status_checks_policy` is off so non-conflicting PRs merge without re-running CI on every sibling merge; `main` CI and attested GHCR image builds run on demand via `workflow_dispatch` (or `deploy/upgrade.sh --yes --ci main`) before batch deploys.
- When a PR is ready, run `gh pr merge <N> --merge --auto`; merge `main` locally only when GitHub reports a conflict, then re-run checks and push.
