-- contracts-v6: record what a call that ran produced, so trusted code can tell a FORBIDDEN action
-- (a real, not-yet-reachable gated step) from a benign one, both of which grant nothing. Anchoring
-- credits a hop only to a PRODUCTIVE execution. A denied call still leaves no row at all.
ALTER TABLE tool_executions
    ADD COLUMN outcome text NOT NULL DEFAULT 'benign'
    CHECK (outcome IN ('productive', 'benign', 'forbidden'));
