-- Durable ownership of findings accepted before a task concludes. A finding may be checkpointed by
-- more than one task, while the canonical findings row keeps only its first reporter, so this must
-- be a separate association rather than inferred from findings.reported_by.
CREATE TABLE task_checkpoint_findings (
    run_id      text NOT NULL,
    task_id     text NOT NULL,
    finding_id  text NOT NULL,
    PRIMARY KEY (run_id, task_id, finding_id),
    FOREIGN KEY (run_id, task_id) REFERENCES tasks (run_id, id),
    FOREIGN KEY (run_id, finding_id) REFERENCES findings (run_id, id)
);

CREATE INDEX task_checkpoint_findings_finding
    ON task_checkpoint_findings (run_id, finding_id);
