## Revisits

A task whose title starts `Revisit:` checks whether a shipped fix or rule held after ~14d
and advances it along the Escalation & Compression Ladder (observe → temporary prose →
statistical/revisit verification → `$0` deterministic code → compress/retire prose).

1. Count errors with `board errors --since <deploy time>` for each watch its body names.
   Records older than `error_retention_days` (35 by default) are gone: say so when cut.
2. Read routed feedback items and their reports. For setup, hook, or prompt/rule changes,
   also run `bun ~/.config/agents/factory/cli.js evolve --days 14 --evaluate` (when
   available) so `lab evaluate` before/after statistical verdicts inform the outcome.
3. Choose one outcome:
   - **`held`** (under bar, no regression): if the fix was a temporary prose rule with a
     deterministic predicate, file a `p3` proposal to compile it into a `$0` hook, checker,
     or lint and compress/retire the superseded prose; if a `$0` check already shipped,
     verify superseded prose is retired.
   - **`adjust`** (over bar, recurring `>= 3x`, or values no longer fit): file a proposal
     with the counts and change (parent the revisit on the same board; across boards
     mention it in the body), escalating recurring prose fixes to `$0` deterministic
     enforcement instead of adding more prose. For a user-chosen value, `ask_user` instead.
   - **`revert`** (regression worse than baseline or harmful side effects): file a proposal
     to revert or retire the change with counts and evidence (never silently delete
     history), or `ask_user` for user-chosen values.
4. Add a `decision` note starting `revisit: held`, `revisit: adjust`, or `revisit: revert`
   with counts, window, bar, and `factory evolve --evaluate` / ladder outcome. Add it to
   each fixed task it watches and to each watched feedback item so reporters see the answer.
5. Park the revisit in `review` with a note naming the outcome and counts.
