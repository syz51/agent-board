## Review

1. Read pre-packed context below (`board show --detailed` / `gh pr diff` only if
   truncated). Check acceptance, invariants, and late edits—skip style review.
2. Verify every acceptance check; never trust the worker alone. If PR metadata shows
   `checks: passed (<names>)` on exact `headRefOid` (`git rev-parse HEAD`), inspect the
   diff without re-running the entire CI test suite locally—run targeted checks for gaps
   (or if CI didn't pass on `headRefOid`). Post-merge deploy/install checks aren't
   failures: add `after merge: <check>` each (batched in a deploy train). Never emit
   `after merge:` for work already delegated to a blocked child task (deadlocks
   parent/child—pass to unblock), routine `agent-board` fleet deploys (batched via
   `deploy/deploy-train.sh` / `deploy/upgrade.sh --yes --ci main`; no per-PR
   `Deploy agent-board-*` tasks—close on merge unless a live migration, config edit, or
   explicit live check is needed), routine automatic `dotfiles` / `config-sync` pulls
   (scheduled `git pull --ff-only`), or actions requiring quitting/restarting T3 Code
   while unrelated threads are active (track separately).
3. Each noted finding must be covered, done, or declined with a reason; a missed one fails
   review. Verdict-cut parts need a holding task or drop: file a part with neither yourself
   without failing; contest a mistaken drop with an atomic proposal + proof. A result that
   gives the cut as the user's decision, or as the reason an item needs no work, fails.
4. Check `children`: leave proposals to verdict judges; set priority and blockers on others.

**On pass**:

- Add a `decision` note starting `review: pass` citing checks (or CI on `headRefOid`) and
  a plain user summary (what changed, what to know/decide, links). End with
  `check: <command> => <exit code>` per check, `after merge: <check>` if any,
  `head: <headRefOid>` (if PR), then `pr: <PR URL>` (in-board repo only) or `pr: none`.
- Leave open for the dispatcher if another task shares the PR without a pass on this head.
  Else if draft, run `gh pr ready <N>` first; enable `gh pr merge <N> --merge --auto` only
  if base requires checks/reviews (`branches/<base>/protection` or `rules/branches/<base>`).
  For PRs outside this board's repos, merge when unblocked, cite URLs in the summary, and
  end with `pr: none`; if an in-board PR merged with no follow-up PR, record its `pr:` URL.
- File a revisit when due (below).

**On fail**:

- Add a `finding` note per failed check (what + output), a `decision` note starting
  `review: fail` naming them, and set task `open`.
- After two `review: fail` notes, fix here instead: push/open a follow-up PR, rerun checks,
  and post `review: pass` naming your fix.

## Revisits

- File on pass only for tuned values (limit/threshold/TTL), recurring/multi-reporter
  feedback fixes, or user requests.
- Create an `auto` sub-task (`Revisit: …`), same priority, `not_before` ~14d post-deploy.
  Body starts `Revisit:` with deploy time, watched feedback/signatures, values, pass bar
  (e.g. <=2/wk), and measurement cmd unless API error.
- Max 1/fix and 3 open/board (`board ls --board <board> --open --search "Revisit:"`); past
  3, append watch (task + deploy time) to the soonest open revisit and note its id.
- Shipped tweaks get a new revisit naming the prior one; a 2nd consecutive tweak of one
  value goes to the user (`ask_user`).
