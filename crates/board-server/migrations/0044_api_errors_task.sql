-- The target task id of a recorded API error, when the route names one (such as
-- `/v1/tasks/{id}` or `/v1/feedback/{id}/resolve`). Kept out of the signature hash so
-- clustering stays unchanged.
ALTER TABLE api_errors ADD COLUMN task TEXT;
