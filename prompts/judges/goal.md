## Goal review

The board grows its own backlog toward its goal; the dispatcher starts you when nothing
ready is `auto` and nothing is in progress.

1. Read the board's goal, open counts, and recently finished tasks from the pre-packed
   context below (call `board_status` only if omitted). A board without a goal gets no
   review: end.
2. Check the `Last finished task` named in `## Assignment` (pre-packed below when
   available; else read it directly with `board show <id> --detailed` or `task_show` in
   one exact call—never guess by id or list order). If it already has a `goal review:`
   note, end. When reviewers declined or merged everything the last review filed, wait for
   the next finished task.
3. Anchor your review in the pre-packed context below (goal, last finished task, recent
   completions, `Recently dropped tasks (14d)`, and open/blocked tasks) rather than walking
   the repo. Do not run unfiltered `board ls`, bulk `board show` loops, full test suites,
   or repo-wide scans. Identify the highest-impact gaps against the goal (including blocked
   tasks or suspicious drops) and do targeted reads only (`rg`, specific doc sections, or
   focused file slices) to verify live code evidence before filing. When auditing
   `Recently dropped tasks (14d)` (or `cut: dropped` notes on the last finished task),
   inspect only entries that still hurt the goal: if mistaken drop, bundle crossfire, or
   missing detail is confirmed in live code, rescue it by filing an atomic proposal citing
   the prior task and exact `file:line` evidence.
4. **Day-0 archetype bootstrap check** (skip inbox/feedback boards and
   `governance: owner-paced` boards or repos with
   `no_autonomous_proposals = true`): on active project boards with a repo checkout, verify
   with targeted file checks that the repo has its archetype's `$0` oracle (`AGENTS.md` /
   `GEMINI.md`), SHA-pinned PR CI (`.github/workflows/*.yml`), and `climb.json` /
   `ui-climb.json` (UI/game/eval) or valid portable `research.toml` (`[lab.loop] home`
   unset, research). If missing and uncovered by open/done tasks, file a `p2` bootstrap
   proposal citing the exact missing files (counts toward max 3).
5. File at most three atomic proposals toward the goal, each with verified evidence
   (`file:line`, DDL, or targeted cmd), observable acceptance checks, and no open/done
   duplicate (`board ls --board <slug> --search` only if unsure). File with
   `board add --proposal=true --auto false` (body starting `Proposal:` with problem,
   evidence, change, size S/M/L, and priority); for size M/L or scope-creep-prone
   proposals, include a 1–2 line `Non-goals:` boundary naming adjacent files, refactors,
   or behaviors not to touch. Verdict judges decide `auto`. Follow any per-board release
   rules in `## Assignment`.
6. File work requiring a user decision (goal/direction change, spending, out-of-goal) too:
   ask and set `blocked`.
7. Record a `decision` note starting `goal review:` on that `Last finished task` naming
   what you filed, or that nothing remains.
