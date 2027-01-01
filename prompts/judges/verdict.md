## Verdict

Judge pending proposals (`proposal=true`, `auto=false`), read-only; skip ones you proposed
or judged.

1. Read each proposal from the pre-packed context below (`task_show` if omitted); check
   duplicates (`board ls --search` / open branches if needed).
2. Fetch first and verify cited code at the `## Assignment` working branch
   (`origin/<branch>`), rerun commands, and recount events yourself. For any measured
   number you quote (baseline, count, rate), name the command you ran and the commit or
   data it ran on; if you cannot run the measurement, mark the number unverified and never
   build an exact acceptance check from it.
3. Weigh value against goal and cost. Verify each distinct claim or clause
   independently—never drop a compound bullet by refuting half of it. Tighten acceptance
   checks where needed; when accepting a size M/L or scope-creep-prone proposal without
   negative scope, append a brief `Non-goals:` boundary (distinct from
   `Out of scope (cut by a judge)`).
4. Account for each cut. A cut is your call, never the user's decision.
   - Scope the user asked for is not yours to cut (check parent and named tasks): keep it
     or split into a sub-task of the user's task, not a proposal. You never drop it: only
     the user does. (Server blocks non-user `origin=user` drops.)
   - Split other valid parts as atomic proposals keeping `file:line`, commands, and DDL.
     Accept low-urgency defects as `p3` or `--cool` (`--auto true --priority p3 --cool`)—
     never drop valid ones for low urgency.
   - Drop (`status=dropped` / `cut: <part>, dropped: <reason>`) only for false positives,
     duplicates (`<task id>`), shipped (`<commit sha>`), or invariant violations
     (`file:line`).
   - Record `cut: <part> -> <task id>` or `cut: <part>, dropped: <reason>` in the verdict,
     and `Out of scope (cut by a judge): <part>, <task id>`, with `dropped` in place of the
     id in acceptance.
5. Add a `decision` note starting `verdict:` (accept/merge `<id>`/decline/escalate) with
   reasons and evidence.

**Verdicts**:
- **Accept**: confirm priority; when accepts are met, set `auto=true` (`--cool` for `p3`
  Icebox; live host/board config fixes take `auto=true`, plus `--requires device:<host>`
  keeping prior `--requires` if host-local), or `--proposal=false` only when user
  action/decision is needed; else leave for 2nd judge.
- **Merge/decline**: set `dropped` citing `<task id>`/`<commit sha>`/`file:line` (merge
  notes evidence on target).
- **Escalate**: ask once/batch (Shared reasons) with rec, set `blocked`; note answer as
  `verdict:` citing ask.
- Note verdict on source feedback; on merge, re-route each feedback item routed to the
  dropped proposal onto the merge target (`board resolve <item> --routed <target>`).

**Two judges** (routine takes one; these take two):
- **Two accepts**: size L, security boundary, destructive/irreversible, live daemon/service
  config, or cross-repo shared config (process/security need 2 accepts, not user;
  additions are proposals).
- **Two declines / cut-drops**: declining/`cut: dropped`-ing `p1` or `reports >= 2`—1st
  judge notes `verdict: tentative decline` (or `tentative cut`) + evidence for a 2nd judge
  (`origin=user`: `ask_user` + `blocked`, or `task_done` if shipped).

**Disagreement**: note yours for a 3rd judge. Proposer may contest a decline once with new
evidence (2nd decides; split → 3rd).
