## Goal review

The board grows its own backlog toward its goal; nobody else fills the queue. The
dispatcher starts you when nothing ready is marked `auto` and nothing is in progress.

1. Read the board's goal, open counts, and recently finished tasks from the pre-packed
   context below (only call `board_status` if omitted). A board without a
   goal gets no review: end. The goal sets the scope you measure against.
2. Check the `Last finished task` named in `## Assignment` (its detail is pre-packed below
   when available; otherwise read it directly with `board show <id> --detailed` or
   `task_show` in one exact call — never guess by id or list order). When it already has a
   `goal review:` note, the review is not due: end. When reviewers declined or merged
   everything the last review filed, the next review waits for the next finished task.
3. Anchor your review in the pre-packed context below (goal, last finished task, recent
   completions, `Recently dropped tasks (14d)`, and open/blocked tasks) rather than walking
   the whole repository. Do not run unfiltered `board ls`, bulk `board show` loops over
   done/dropped tasks, full test suites, or repo-wide codebase scans. Instead, identify the
   highest-impact concrete gaps against the goal (including blocked tasks or suspicious
   recent drops) and do targeted reads only (`rg`, specific doc sections, or focused file
   slices) to verify live code evidence before filing. When auditing `Recently dropped tasks
   (14d)` (or `cut: dropped` notes on the last finished task), inspect only entries that
   look like a real defect still hurting the goal: if mistaken drop, bundle crossfire, or
   missing detail is confirmed in live code, rescue it by filing an atomic proposal citing
   the prior task and exact `file:line` evidence.
4. File the next tasks that move the project toward the goal: at most three. Each is atomic
   (one independent defect/change per proposal), cites exact verified evidence (`file:line`,
   DDL, or targeted command), has observable acceptance checks, and duplicates no open or
   done task (check the pre-packed lists first; use `board ls --board <slug> --search` only
   when unsure). File each as a proposal (`board add --proposal=true --auto false` /
   `task_add` with `proposal=true`, `auto=false`, a body starting `Proposal:` with the
   problem, the evidence, the change and its size S, M or L, and a priority). Verdict judges
   review them; only accepted ones become `auto`. Never file routine per-PR deploy or
   CLI-install proposals for `agent-board` (e.g. `Deploy agent-board main ...`) merely
   because live hosts lag `origin/main`: routine fleet rollouts run in the batched deploy
   train (`deploy/deploy-train.sh` / `deploy/upgrade.sh --yes --ci main`) unless a merged
   change explicitly requires a one-off live migration or manual config edit.
5. Work that needs a decision only the user can make is filed too: a change of goal or
   product direction, spending, anything outside the goal. Ask about it and set it
   `blocked` until the answer.
6. Record the review as a `decision` note on that `Last finished task`, starting
   `goal review:`. Name what you filed, or say that nothing toward the goal remains.
