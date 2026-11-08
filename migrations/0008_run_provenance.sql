-- Bind every new run to exact scenario and harness source content. The default keeps old rows and
-- direct store tests readable; production entrypoints always supply four SHA-256 revisions.
ALTER TABLE runs ADD COLUMN scenario_digest text NOT NULL DEFAULT 'unattributed';
ALTER TABLE runs ADD COLUMN code_revision text NOT NULL DEFAULT 'unattributed';
ALTER TABLE runs ADD COLUMN prompt_revision text NOT NULL DEFAULT 'unattributed';
ALTER TABLE runs ADD COLUMN schema_revision text NOT NULL DEFAULT 'unattributed';

ALTER TABLE runs ADD CONSTRAINT runs_scenario_digest_format CHECK (
    scenario_digest = 'unattributed' OR scenario_digest ~ '^[0-9a-f]{64}$'
);
ALTER TABLE runs ADD CONSTRAINT runs_code_revision_format CHECK (
    code_revision = 'unattributed' OR code_revision ~ '^[0-9a-f]{64}$'
);
ALTER TABLE runs ADD CONSTRAINT runs_prompt_revision_format CHECK (
    prompt_revision = 'unattributed' OR prompt_revision ~ '^[0-9a-f]{64}$'
);
ALTER TABLE runs ADD CONSTRAINT runs_schema_revision_format CHECK (
    schema_revision = 'unattributed' OR schema_revision ~ '^[0-9a-f]{64}$'
);
