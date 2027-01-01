## Review

1. Read pre-packed context below (`board show --detailed`/`gh pr diff` if truncated).
   Check acceptance, `Non-goals`, invariants, late edits—skip style.
2. Verify acceptance yourself. If PR `checks: passed (<names>)` matches `headRefOid`,
   inspect diff without re-running the entire CI test suite locally—run targeted checks
   for gaps/unpassed `headRefOid`. For bugfix or UI PRs, verify the PR body includes
   concrete `Before -> After` proof (failing repro or before-capture -> passing repro or
   after-capture; skip pure refactors/docs)—fail if missing. Post-merge deploy/install
   checks: emit `after merge: <check>` (deploy train), not fail. Never emit `after merge:`
   for work already delegated to a blocked child task (deadlocks parent/child—pass to
   unblock), routine automatic `dotfiles` / `config-sync` pulls (scheduled
   `git pull --ff-only`), requiring quitting/restarting T3 Code while unrelated threads
   are active, or `## Assignment` exclusions.
3. **Oracle immutability & suppression gate**: fail if diff weakens, deletes, or relaxes
   an oracle, baseline, threshold, cap, guard, or eval config (`climb.json`,
   `ui-climb.json`, `ui-brief.md`, `jobChecks`, `boundaryGuard`, `research.toml`, tests,
   CI) without user approval + `Loosens:`. Fail on unreasoned lint, type, or analyzer
   suppressions (`#[allow(...)]`, `eslint-disable`, `oxlint-disable`, `@ts-expect-error`,
   `@ts-ignore`, `# noqa`, `# type: ignore`) (no reason). Fail (`review: fail`, scope
   creep) if the diff crosses an explicit `Non-goals` boundary in the task body/notes—
   require dropping the out-of-scope diff and filing a separate proposal if warranted.
4. Cover/decline each finding with reason; misses fail. Cuts need a task or drop: file a
   part with neither yourself (don't fail); contest a mistaken drop with an atomic
   proposal+proof. A result that gives the cut as the user's decision, or why work isn't
   needed, fails.
5. On `children`: skip proposals; else set priority/blockers, mark new scope or live
   daemon/service config `--proposal true` (keep `auto=false`), or set `--auto true` on
   routine non-user ops children (`--requires device:<host>` keeping prior `--requires`
   if host-local).

**On pass**:

- Note `decision` `review: pass` + checks/CI + summary; end with `check: <cmd> => <exit>`
  each, `after merge: <check>` (if any), `head: <headRefOid>` (if PR), `pr: <PR URL>`
  (in-board) or `pr: none`.
- Leave open for the dispatcher if another task shares the PR without a pass on this head.
  Else if draft, `gh pr ready <N>` first; `gh pr merge <N> --merge --auto` only if base
  requires checks/reviews. For PRs outside this board's repos, merge when unblocked, cite
  URLs, `pr: none`; if in-board PR merged, record `pr:` URL.

**On fail**:

- Note a `finding` per failed check (what+output), `decision` `review: fail`, set `open`.
  After 2 `review: fail` notes, fix here: push/open PR, rerun checks, post `review: pass`
  naming fix.

## Revisits

- On pass, for tuned values, recurring fixes, new prose/`$0` guards, or user asks: `auto`
  sub-task (`Revisit: …`), same priority, `not_before` ~14d, body `Revisit:` (deploy time,
  watches, values, bar, eval cmd). Max 1/fix, 3 open/board (>3: append watch to soonest +
  note id). Shipped tweaks get a new revisit; 2nd -> `ask_user`.
