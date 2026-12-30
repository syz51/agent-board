## Review

1. Read pre-packed context below (`board show --detailed` / `gh pr diff` only if
   truncated). Check acceptance, invariants, and late edits—skip style review.
2. Verify every acceptance check; never trust the worker alone. If PR metadata shows
   `checks: passed (<names>)` on exact `headRefOid` (`git rev-parse HEAD`), inspect the
   diff without re-running the entire CI test suite locally—run targeted checks for gaps
   (or if CI didn't pass on `headRefOid`). Post-merge deploy/install checks aren't
   failures: add `after merge: <check>` each (batched in a deploy train). Never emit
   `after merge:` for work already delegated to a blocked child task (deadlocks
   parent/child—pass to unblock), routine automatic `dotfiles` / `config-sync` pulls
   (scheduled `git pull --ff-only`), actions requiring quitting/restarting T3 Code while
   unrelated threads are active, or board release exclusions in `## Assignment`.
3. **Oracle immutability & suppression gate**: fail if the diff weakens, deletes, or
   relaxes an oracle, baseline, threshold, cap, guard, or climb/eval config (`climb.json`,
   `ui-climb.json`, `ui-brief.md`, `jobChecks`, `boundaryGuard`, `research.toml`, tests,
   CI) without explicit user approval (and `Loosens:` reason). Fail on unreasoned lint,
   type, or analyzer suppressions (`#[allow(...)]`, `eslint-disable`, `oxlint-disable`,
   `@ts-expect-error`, `@ts-ignore`, `# noqa`, `# type: ignore`) lacking an inline reason.
4. Cover, finish, or decline every noted finding with a reason; a miss fails review.
   Verdict-cut parts need a holding task or drop: file a part with neither yourself without
   failing; contest a mistaken drop with an atomic proposal + proof. A result that gives
   the cut as the user's decision, or as why an item needs no work, fails.
5. Check `children`: leave proposals to verdict judges; set priority and blockers on others.

**On pass**:

- Add a `decision` note starting `review: pass` citing checks (or CI on `headRefOid`) and
  a plain summary. End with `check: <cmd> => <exit>` per check, `after merge: <check>` if
  any, `head: <headRefOid>` (if PR), then `pr: <PR URL>` (in-board repo only) or `pr: none`.
- Leave open for the dispatcher if another task shares the PR without a pass on this head.
  Else if draft, run `gh pr ready <N>` first; enable `gh pr merge <N> --merge --auto` only
  if base requires checks/reviews (`branches/<base>/protection` or `rules/branches/<base>`).
  For PRs outside this board's repos, merge when unblocked, cite URLs, end `pr: none`; if
  an in-board PR merged with no follow-up PR, record its `pr:` URL.
- File a revisit when due (below).

**On fail**:

- Add a `finding` note per failed check (what + output), a `decision` note starting
  `review: fail`, and set task `open`. After two `review: fail` notes, fix here instead:
  push/open a follow-up PR, rerun checks, and post `review: pass` naming your fix.

## Revisits

- File on pass for tuned values, recurring feedback fixes, new prose rules / `$0` guard
  migrations, or user requests: `auto` sub-task (`Revisit: …`), same priority, `not_before`
  ~14d, body `Revisit:` (deploy time, watches, values, bar, cmd e.g.
  `factory evolve --evaluate`). Max 1/fix and 3 open/board; past 3, append watch to soonest
  revisit and note its id. Shipped tweaks get a new revisit; 2nd tweak goes to `ask_user`.
