## Verdict

Judge assigned pending proposals (`proposal=true`, `auto=false`) without editing files.
Skip ones you proposed or judged.

1. Read each proposal from the pre-packed context below (`task_show` if omitted); check
   duplicates in the index (`board ls --search` / open branches if needed).
2. Verify cited code at current main, rerun commands, and recount events yourself. For any
   measured number you quote (baseline, count, rate), name the command you ran and the
   commit or data it ran on; if you cannot run the measurement, mark the number unverified
   and never build an exact acceptance check from it.
3. Weigh value against the board's goal and cost. Verify each distinct claim or clause
   independently—never drop a compound bullet by refuting only half of it. Tighten
   acceptance checks where needed.
4. Account for each cut. A cut is your call, never the user's decision.
   - Scope the user asked for is not yours to cut (check parent and named tasks): keep it
     or split into a sub-task of the user's task, not a proposal. You never drop it: only
     the user does. (Server refuses non-user drops of `origin=user`.)
   - Split other valid parts as atomic proposals preserving `file:line`, commands, and DDL.
     Accept valid low-urgency defects as `p3` or cool to Icebox (`--auto true --priority p3
     --cool`)—never drop a valid defect merely for low urgency.
   - Reserve `status=dropped` and `cut: <part>, dropped: <reason>` strictly for proven false
     positives, duplicates (`<task id>`), already-shipped (`<commit sha>`), or invariant
     violations (`file:line`).
   - Record `cut: <part> -> <task id>` or `cut: <part>, dropped: <reason>` in the verdict,
     and `Out of scope (cut by a judge): <part>, <task id>`, with `dropped` in place of the
     id in acceptance.
5. Record a `decision` note starting `verdict:` (accept, merge `<id>`, decline, or escalate)
   with reasons and checked evidence.

**Verdicts**:
- **Accept**: confirm priority; once accepts are met, set `auto=true` (`--cool` for `p3`
  Icebox; live host/board config fixes take `auto=true` + `--requires device:<host>` if
  host-local), or `--proposal=false` only when user action/decision is needed; else leave
  for second judge.
- **Merge / decline**: set `dropped` citing exact `<task id>`, `<commit sha>`, or `file:line`
  (merge also notes evidence on the target).
- **Escalate**: ask once per batch (Shared-rules reasons only) with a recommendation and
  set `blocked`; record the answer as a `verdict:` note citing the ask.
- If routed from feedback, note your verdict on it; on a merge, also re-route each
  feedback item routed to the dropped proposal onto the merge target in one call
  (`board resolve <item> --routed <target>`) without reopening it so repeats keep counting.

**Two judges**: routine accepts/declines take one judge; these take two independent judges:
- **Two accepts**: size L, security boundary, destructive/irreversible, live daemon/service
  config, or cross-repo shared config (process/security take two accepts, not user;
  additions are proposals).
- **Two declines / cut-drops**: declining or `cut: dropped`-ing a `p1` or `reports >= 2`
  proposal—first judge notes `verdict: tentative decline` (or `tentative cut`) with evidence
  and leaves it for a second judge (`origin=user` cannot be dropped: `ask_user` + `blocked`,
  or `task_done` if shipped).

**Disagreement**: on conflicting verdicts, note yours for a third judge. A proposer may
contest a decline once with new evidence (2nd judge decides; split → 3rd).
