-- Evidence-backed relationships: a finding may name a link from its subject to another resource
-- (e.g. a CI runner whose output references a database). Stored as an optional jsonb list on the
-- finding so it reuses the existing finding/evidence infrastructure rather than a new graph table.
-- Each relation is a model CLAIM that trusted code has already checked cites real evidence whose
-- quote contains both resource identifiers; it is never a simulator-verified fact. Backward
-- compatible: existing findings default to an empty list.
ALTER TABLE findings
    ADD COLUMN relations jsonb NOT NULL DEFAULT '[]';
