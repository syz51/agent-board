-- Trail Rule detail on claim_refusals: every refused claim and every held claim
-- (task_add claim=true on a paused or full board) records its cause (rule, numbers,
-- slot-holding task ids) and kind ('refused' | 'held') alongside time, agent, and task.
ALTER TABLE claim_refusals ADD COLUMN cause TEXT NOT NULL DEFAULT '';
ALTER TABLE claim_refusals ADD COLUMN kind TEXT NOT NULL DEFAULT 'refused';
