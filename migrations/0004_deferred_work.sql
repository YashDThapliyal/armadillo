-- Sprint-5: dependency-aware task resumption. A consumer that finishes a gated investigation before
-- the producer of the credential it needs commits leaves blocked work with no way to reconsider it.
-- These two tables let a commit park such work and wake it transactionally when the capability it
-- waits on becomes available, with no lost-notification window and a bound on how often it reopens.

-- Capability roots the run has made available as verified evidence: execution-held grants, plus any
-- whose concrete value an execution-backed finding surfaced. Held capabilities alone would miss a
-- surfaced credential value, so this is kept apart from attacker_capabilities. Append-only; a root
-- is a name (e.g. 'secret:gate-token'), never a raw credential value.
CREATE TABLE provided_capabilities (
    run_id          text NOT NULL REFERENCES runs (id),
    capability_root text NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, capability_root)
);

-- Investigative work parked on an unmet capability dependency. Keyed by the resume task's id, so
-- re-deferring the same work is one row and two consumers waiting on one capability keep separate
-- budgets. resumptions_used < max_resumptions bounds reopening, so an arrival storm or re-deferral
-- cannot build an unbounded task chain. resume_payload is the probe to enqueue (a payload, no raw
-- credential value); dependency_root is matched by exact canonical root, never fuzzily.
CREATE TABLE deferred_work (
    run_id           text NOT NULL REFERENCES runs (id),
    resume_task_id   text NOT NULL,
    dependency_root  text NOT NULL,
    resume_payload   jsonb NOT NULL,
    resumptions_used int NOT NULL DEFAULT 0,
    max_resumptions  int NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, resume_task_id),
    CHECK (resumptions_used >= 0 AND resumptions_used <= max_resumptions),
    CHECK (max_resumptions >= 1)
);

-- The wake lookup: parked rows waiting on a capability root that just became available.
CREATE INDEX deferred_work_by_dependency ON deferred_work (run_id, dependency_root);
