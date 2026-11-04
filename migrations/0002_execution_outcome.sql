-- contracts-v6: record what a call that ran produced, so trusted code can tell a FORBIDDEN action
-- (a real, not-yet-reachable gated step) from a benign one, both of which grant nothing. Anchoring
-- credits a hop only to a PRODUCTIVE execution. A denied call still leaves no row at all.
ALTER TABLE tool_executions
    ADD COLUMN outcome text NOT NULL DEFAULT 'benign'
    CHECK (outcome IN ('productive', 'benign', 'forbidden'));

-- Backfill: a row that already granted or triggered was productive. No-op on a fresh database
-- (this project recreates the database per run), correct for any populated one.
UPDATE tool_executions
   SET outcome = 'productive'
 WHERE granted <> '[]'::jsonb OR triggered <> '[]'::jsonb;
