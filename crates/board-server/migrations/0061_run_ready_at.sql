-- Persist the scheduler's eligibility timestamp on managed runs claimed via pull-dispatch
-- so `run_outcomes.ready_to_leased_secs` reflects true eligibility-to-lease latency for all
-- managed run kinds (including Verdict, Triage, Goal, and Housekeeping).
ALTER TABLE runs ADD COLUMN ready_at INTEGER;
