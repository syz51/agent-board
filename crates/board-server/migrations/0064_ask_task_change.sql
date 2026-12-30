-- The task change an ask carries (docs/API.md, "User-approved task drops"): JSON of the
-- task action the server applies when the user answers with the ask's approving option.
ALTER TABLE asks ADD COLUMN task_change TEXT;
