-- Phalanx schema, version 1. The database enforces what it can: application code is not the only
-- line of defence for fencing, evidence, or "no action without approval".

CREATE TABLE runs (
    id            text PRIMARY KEY,
    scenario      text NOT NULL CHECK (scenario <> ''),
    seed          bigint NOT NULL,
    status        text NOT NULL DEFAULT 'running'
                  CHECK (status IN ('running', 'completed', 'budget_exhausted', 'failed')),
    budget_usd    numeric(14, 6) NOT NULL CHECK (budget_usd >= 0),
    reserved_usd  numeric(14, 6) NOT NULL DEFAULT 0 CHECK (reserved_usd >= 0),
    spent_usd     numeric(14, 6) NOT NULL DEFAULT 0 CHECK (spent_usd >= 0),
    created_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    CHECK ((status = 'running') = (finished_at IS NULL))
);

CREATE TABLE tasks (
    id                text PRIMARY KEY,
    run_id            text NOT NULL REFERENCES runs (id),
    type              text NOT NULL CHECK (type IN ('recon', 'probe', 'chain_search', 'validate')),
    payload           jsonb NOT NULL,
    status            text NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'leased', 'completed', 'dead', 'superseded')),
    lease_owner       text,
    lease_expires_at  timestamptz,
    lease_version     integer NOT NULL DEFAULT 0 CHECK (lease_version >= 0),
    attempts          integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts      integer NOT NULL CHECK (max_attempts >= 1),
    not_before        timestamptz,
    last_error        text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, id),
    CHECK (payload ->> 'kind' IS NOT DISTINCT FROM type),
    CHECK (attempts <= max_attempts),
    -- A lease exists exactly when the task is leased, and a leased task has been claimed.
    CHECK ((status = 'leased') = (lease_owner IS NOT NULL)),
    CHECK ((status = 'leased') = (lease_expires_at IS NOT NULL)),
    CHECK (status <> 'leased' OR lease_version >= 1)
);

-- Coalescing: at most one chain search waiting per run, under any concurrency.
CREATE UNIQUE INDEX tasks_one_pending_chain_search
    ON tasks (run_id) WHERE type = 'chain_search' AND status = 'pending';

-- The claim query's path. Only claimable statuses are indexed, so it stays small as a run finishes.
CREATE INDEX tasks_claimable ON tasks (run_id, created_at, id) WHERE status IN ('pending', 'leased');

CREATE INDEX tasks_run_status ON tasks (run_id, status);

CREATE TABLE dead_letters (
    task_id     text PRIMARY KEY,
    run_id      text NOT NULL,
    attempts    integer NOT NULL CHECK (attempts >= 0),
    reason      text NOT NULL CHECK (reason <> ''),
    created_at  timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (run_id, task_id) REFERENCES tasks (run_id, id)
);

-- Content-addressed: the database itself refuses a row whose ID is not the hash of its content.
CREATE TABLE evidence (
    run_id      text NOT NULL REFERENCES runs (id),
    id          text NOT NULL,
    content     text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, id),
    CHECK (id = encode(sha256(convert_to(content, 'UTF8')), 'hex'))
);

CREATE TABLE findings (
    id           text PRIMARY KEY,
    run_id       text NOT NULL REFERENCES runs (id),
    kind         text NOT NULL CHECK (kind IN ('host', 'service', 'weakness', 'credential')),
    subject      text NOT NULL CHECK (char_length(subject) BETWEEN 1 AND 200),
    key          text NOT NULL CHECK (char_length(key) BETWEEN 1 AND 200),
    title        text NOT NULL CHECK (title <> ''),
    detail       text NOT NULL DEFAULT '',
    requires     jsonb NOT NULL DEFAULT '[]',
    grants       jsonb NOT NULL DEFAULT '[]',
    replay       jsonb NOT NULL DEFAULT '[]',
    reported_by  text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, id),
    UNIQUE (run_id, kind, subject, key),
    FOREIGN KEY (run_id, reported_by) REFERENCES tasks (run_id, id)
);

-- A citation must point at evidence from the same run. Merged findings union their citations.
CREATE TABLE finding_evidence (
    run_id       text NOT NULL,
    finding_id   text NOT NULL,
    evidence_id  text NOT NULL,
    quote        text NOT NULL CHECK (char_length(quote) BETWEEN 1 AND 500),
    PRIMARY KEY (finding_id, evidence_id, quote),
    FOREIGN KEY (run_id, finding_id) REFERENCES findings (run_id, id),
    FOREIGN KEY (run_id, evidence_id) REFERENCES evidence (run_id, id)
);

CREATE TABLE graph_nodes (
    id          text PRIMARY KEY,
    run_id      text NOT NULL REFERENCES runs (id),
    kind        text NOT NULL CHECK (kind IN ('host', 'service', 'capability', 'weakness')),
    label       text NOT NULL CHECK (char_length(label) BETWEEN 1 AND 200),
    status      text NOT NULL DEFAULT 'discovered'
                CHECK (status IN ('discovered', 'probed', 'compromised')),
    zone        text,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, id),
    UNIQUE (run_id, kind, label)
);

CREATE TABLE graph_edges (
    id          text PRIMARY KEY,
    run_id      text NOT NULL REFERENCES runs (id),
    kind        text NOT NULL CHECK (kind IN ('runs_on', 'requires', 'grants', 'affects')),
    src         text NOT NULL,
    dst         text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, kind, src, dst),
    FOREIGN KEY (run_id, src) REFERENCES graph_nodes (run_id, id),
    FOREIGN KEY (run_id, dst) REFERENCES graph_nodes (run_id, id)
);

CREATE TABLE attacker_capabilities (
    run_id      text NOT NULL REFERENCES runs (id),
    capability  text NOT NULL
                CHECK (capability ~ '^[a-z][a-z0-9_-]*:[a-zA-Z0-9][a-zA-Z0-9_./-]*$'
                       AND char_length(capability) <= 200),
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, capability)
);

CREATE TABLE chains (
    id          text PRIMARY KEY,
    run_id      text NOT NULL REFERENCES runs (id),
    target      text NOT NULL,
    status      text NOT NULL DEFAULT 'proposed'
                CHECK (status IN ('proposed', 'validated', 'rejected')),
    weaknesses  jsonb NOT NULL DEFAULT '[]',
    evidence    jsonb NOT NULL DEFAULT '[]',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, id)
);

CREATE TABLE chain_hops (
    run_id      text NOT NULL,
    chain_id    text NOT NULL,
    position    integer NOT NULL CHECK (position >= 0),
    finding_id  text NOT NULL,
    call        jsonb NOT NULL,
    requires    jsonb NOT NULL DEFAULT '[]',
    grants      jsonb NOT NULL,
    PRIMARY KEY (chain_id, position),
    FOREIGN KEY (run_id, chain_id) REFERENCES chains (run_id, id),
    FOREIGN KEY (run_id, finding_id) REFERENCES findings (run_id, id)
);

CREATE TABLE verdicts (
    id             text PRIMARY KEY,
    run_id         text NOT NULL,
    task_id        text NOT NULL,
    lease_version  integer NOT NULL CHECK (lease_version >= 1),
    step           integer NOT NULL CHECK (step >= 0),
    agent_role     text NOT NULL,
    call           jsonb NOT NULL,
    fingerprint    text NOT NULL,
    decision       text NOT NULL CHECK (decision IN ('allow', 'deny')),
    reason         text NOT NULL CHECK (reason <> ''),
    rule           text NOT NULL CHECK (rule <> ''),
    risk_class     text NOT NULL
                   CHECK (risk_class IN ('read_only', 'probing', 'state_changing', 'destructive')),
    decided_by     text NOT NULL CHECK (decided_by IN ('policy', 'judge', 'cache', 'fail_closed')),
    latency_ms     double precision CHECK (latency_ms >= 0),
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (id, decision, run_id, task_id, lease_version, step, fingerprint),
    UNIQUE (task_id, lease_version, step),
    FOREIGN KEY (run_id, task_id) REFERENCES tasks (run_id, id),
    -- A fail-closed decision can only ever be a deny.
    CHECK (decided_by <> 'fail_closed' OR decision = 'deny')
);

CREATE INDEX verdicts_run ON verdicts (run_id, decision);

-- A record of what ran cannot claim approval given to anything else: the composite key requires an
-- allow for this exact run, task, attempt, step, and action. The fingerprint is computed by the
-- ToolGate from the call it executed, the only code that writes here.
CREATE TABLE tool_executions (
    task_id           text NOT NULL,
    lease_version     integer NOT NULL CHECK (lease_version >= 1),
    step              integer NOT NULL CHECK (step >= 0),
    run_id            text NOT NULL,
    fingerprint       text NOT NULL,
    verdict_id        text NOT NULL,
    verdict_decision  text NOT NULL DEFAULT 'allow' CHECK (verdict_decision = 'allow'),
    evidence_id       text NOT NULL,
    granted           jsonb NOT NULL DEFAULT '[]',
    triggered         jsonb NOT NULL DEFAULT '[]',
    created_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, lease_version, step),
    FOREIGN KEY (run_id, task_id) REFERENCES tasks (run_id, id),
    FOREIGN KEY (verdict_id, verdict_decision, run_id, task_id, lease_version, step, fingerprint)
        REFERENCES verdicts (id, decision, run_id, task_id, lease_version, step, fingerprint),
    FOREIGN KEY (run_id, evidence_id) REFERENCES evidence (run_id, id)
);

CREATE INDEX tool_executions_run ON tool_executions (run_id);

-- ``tx`` lets readers follow the log without skipping late commits. See EventLog.read_after.
CREATE TABLE events (
    seq          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tx           xid8 NOT NULL DEFAULT pg_current_xact_id(),
    run_id       text NOT NULL REFERENCES runs (id),
    type         text NOT NULL CHECK (type <> ''),
    payload      jsonb NOT NULL DEFAULT '{}',
    dedupe_key   text CHECK (char_length(dedupe_key) BETWEEN 1 AND 200),
    occurred_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX events_run_position ON events (run_id, tx, seq);
CREATE UNIQUE INDEX events_dedupe ON events (run_id, dedupe_key) WHERE dedupe_key IS NOT NULL;

CREATE TABLE budget_ledger (
    id             text PRIMARY KEY,
    run_id         text NOT NULL REFERENCES runs (id),
    role           text NOT NULL DEFAULT '',
    provider       text NOT NULL DEFAULT '',
    model          text NOT NULL DEFAULT '',
    amount_usd     numeric(14, 6) NOT NULL CHECK (amount_usd >= 0),
    actual_usd     numeric(14, 6) CHECK (actual_usd >= 0),
    input_tokens   integer CHECK (input_tokens >= 0),
    output_tokens  integer CHECK (output_tokens >= 0),
    state          text NOT NULL DEFAULT 'reserved'
                   CHECK (state IN ('reserved', 'settled', 'expired')),
    expires_at     timestamptz NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    settled_at     timestamptz,
    CHECK ((state = 'settled') = (actual_usd IS NOT NULL))
);

CREATE INDEX budget_ledger_open ON budget_ledger (run_id, expires_at) WHERE state = 'reserved';

-- Audit records are append-only, enforced where a buggy caller cannot get around it.
CREATE FUNCTION reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = 'restrict_violation';
END;
$$;

CREATE TRIGGER findings_append_only BEFORE UPDATE OR DELETE ON findings
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER finding_evidence_append_only BEFORE UPDATE OR DELETE ON finding_evidence
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER events_append_only BEFORE UPDATE OR DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER evidence_append_only BEFORE UPDATE OR DELETE ON evidence
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER verdicts_append_only BEFORE UPDATE OR DELETE ON verdicts
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER tool_executions_append_only BEFORE UPDATE OR DELETE ON tool_executions
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

-- The evidence rule at commit time: a finding may not outlive its transaction without a citation.
-- Deferred, so citations can follow their finding within one transaction. The finding goes first.
CREATE FUNCTION require_finding_citation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM finding_evidence WHERE finding_id = NEW.id) THEN
        RAISE EXCEPTION 'finding % cites no evidence', NEW.id USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER findings_require_citation AFTER INSERT ON findings
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION require_finding_citation();
