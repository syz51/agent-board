-- Scoped approver-only device tokens (`board admin device <name> --approver`):
-- accepted solely on the `*/approved*` endpoints and refused on every other `/v1` route.
ALTER TABLE devices ADD COLUMN approver INTEGER NOT NULL DEFAULT 0;
