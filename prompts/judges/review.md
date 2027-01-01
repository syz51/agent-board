## Review

1. Read pre-packed context below (`board show --detailed` / `gh pr diff` if truncated).
   Check acceptance, `Non-goals`, invariants, and late edits—skip style.
2. Verify acceptance checks yourself. If PR `checks: passed (<names>)` matches
   `headRefOid` (`git rev-parse HEAD`), inspect diff without re-running the entire CI test
   suite locally—run targeted checks for gaps (or if CI missed `headRefOid`). Post-merge
   deploy/install checks aren't failures: emit `after merge: <check>` (deploy train).
   Never emit `after merge:` for work already delegated to a blocked child task (deadlocks
   parent/child—pass to unblock), routine automatic `dotfiles` / `config-sync` pulls
   (scheduled `git pull --ff-only`), requiring quitting/restarting T3 Code while unrelated
   threads are active, or `## Assignment` exclusions.
3. **Oracle immutability & suppression gate**: fail if the diff weakens, deletes, or
   relaxes an oracle, baseline, threshold, cap, guard, or climb/eval config (`climb.json`,
   `ui-climb.json`, `ui-brief.md`, `jobChecks`, `boundaryGuard`, `research.toml`, tests,
   CI) without user approval + `Loosens:` reason. Fail on unreasoned lint, type, or
   analyzer suppressions (`#[allow(...)]`, `eslint-disable`, `oxlint-disable`,
   `@ts-expect-error`, `@ts-ignore`, `# noqa`, `# type: ignore`) (no inline reason).
   Fail (`review: fail`, scope creep) if the diff crosses an explicit `Non-goals` boundary
   in the task body/notes—require dropping the out-of-scope diff and filing a separate
   proposal if warranted.
4. Address or decline each finding with a reason; a miss fails. Verdict cuts need a task
   or drop: file a part with neither yourself (don't fail); contest a mistaken drop with
   an atomic proposal + proof. A result that gives the cut as the user's decision, or as
   why an item needs no work, fails.
5. Check `children`: leave proposals to verdict judges; on others set priority/blockers
   and mark new scope or live daemon/service config `--proposal true` (keep `auto=false`),
   or set `--auto true` on routine non-user ops children (`--requires device:<host>`
   keeping prior `--requires` if host-local).

**On pass**:

- Note `decision` `review: pass` + checks (or CI on `headRefOid`) + summary; end with
  `check: <cmd> => <exit>` each, `after merge: <check>` (if any), `head: <headRefOid>`
  (if PR), `pr: <PR URL>` (in-board) or `pr: none`.
- Leave open for the dispatcher if another task shares the PR without a pass on this head.
  Else if draft, `gh pr ready <N>` first; `gh pr merge <N> --merge --auto` only if base
  requires checks/reviews (`branches/<base>/protection` or `rules/branches/<base>`). For
  PRs outside this board's repos, merge when unblocked, cite URLs, end `pr: none`; if an
  in-board PR already merged, record its `pr:` URL.

**On fail**:

- Note a `finding` per failed check (what + output), `decision` `review: fail`, set
  `open`. After two `review: fail` notes, fix here: push/open PR, rerun checks, post
  `review: pass` naming fix.

## Revisits

- File on pass for tuned values, recurring feedback, new prose/`$0` guards, or user asks:
  `auto` sub-task (`Revisit: …`), same priority, `not_before` ~14d, body `Revisit:`
  (deploy time, watches, values, bar, eval cmd). Max 1/fix, 3 open/board (past 3: append
  watch to soonest revisit + note id). Shipped tweaks get a new revisit; 2nd tweak ->
  `ask_user`.
