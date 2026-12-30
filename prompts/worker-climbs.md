## Climbs

A climb is a task whose acceptance is a score command or unified `climb` loop
(`bun ~/.config/agents/factory/cli.js climb`, with `ui` as a backwards-compatible alias;
config `climb.json`, `climb.<target>.json`, or `ui-climb.json`). `climb` is strictly a
deterministic evaluator and selector—it never spawns inner coding agents. Work it in
rounds:

1. Run `climb capture` first (`$0` pre-flight: `boundaryGuard`, checks, and Layer 0/1 hard
   gates) and drive deterministic defects to `0` before spending judge calls.
2. For each cohesive committed hypothesis, run `climb round -m "<hypothesis>"` (or the
   task's score command). Every round logs to `decision.tsv`, promotes winners to Champion,
   and auto-reverts committed regressions (and inconclusive metric rounds when configured)
   to Champion.
3. Record every round as a note starting `score:` with the round, verdict
   (`pass|keep|tie|inconclusive|revert|gate_fail|budget`), score/metric/jobCheck/pairwise
   result against the bar, Champion, and baseline, token/call/cost spend, and commit.
4. **Post-win compression (`--simplify`)**: after promoting a Champion, you may commit a
   verified simplification (net complexity/LOC reduction) and run
   `climb round --simplify -m "<why>"` (promotes on `pass`, `keep`, or `tie`; auto-reverts
   regressions).
5. **Plateau recovery (`--structural` / `--tournament`)**: when `climb status` reports a
   plateau, try one bold `--structural` round (for visual/UI climbs) or produce `2..4`
   independent candidate commits/branches from Champion and run
   `climb tournament --candidates <ref1,ref2,...>` (bounded O(N) elimination bracket).
6. Stop when `climb` (or the score command) reports a `pass`, a plateau (after recovery),
   or a spent quota/budget (`budget`): use its verdict, do not judge a plateau yourself.
   Also stop at any budget or round limit the task names, and say which in the last note.
   Confirm `HEAD` matches Champion (`climb status`) before handing over; never ship a
   regressed commit.
7. While it runs, report friction in the climb process (its judges, bar, gates, adapter, or
   skill) with `feedback` about the setup that owns it. A process change accepted on its
   owning board during a climb applies from the next run: start one and note why.
8. **Immutability ban**: Never change the bar, judges or references within a run—nor weaken
   `climb.json`/`ui-climb.json`, `ui-brief.md`, `jobChecks`, `boundaryGuard`, or fixtures.
9. **Owner-decision merge gate**: A climb that changes the design merges only on the user's
   decision: open a draft PR with the Champion report and `decision.tsv` summary, call
   `ask_user` (`Reason: design`) with the report, the PR, the result, which judges scored
   it, the gap to the bar and the budget spent, and set the task `blocked` until the
   answer.
