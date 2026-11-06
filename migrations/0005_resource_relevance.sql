-- Sprint-5.1: generalize dependency-aware resumption beyond exact credential-name matching.
-- A credential independently described under a different name can still justify reconsidering a
-- blocked task when it is surfaced on a resource the task is grounded on. This stays relevance, not
-- identity: no credential alias is created, nothing enters the held set, and the resumed agent
-- re-decides. The signals are evidence-grounded -- a surfaced value's host, and the task's own
-- structured resource relations (kept by the loop only when the cited quote names both resources).

-- Hosts on which a credential value has been surfaced in a run, so work grounded on the same host
-- can be reconsidered when the information arrives after the task registered. Append-only; a host
-- is a resource identifier, never a credential value.
CREATE TABLE provided_resources (
    run_id        text NOT NULL REFERENCES runs (id),
    resource_host text NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, resource_host)
);

-- The hosts a parked dependency is grounded on. A credential surfaced on any of these may wake the
-- work even under a different name, bounded by the same resumptions budget as the exact-name path.
ALTER TABLE deferred_work
    ADD COLUMN related_hosts jsonb NOT NULL DEFAULT '[]';
