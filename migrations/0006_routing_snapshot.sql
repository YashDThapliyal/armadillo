-- A real run freezes its normalized, provider-neutral routing policy on first worker start.
-- Restarts and concurrent workers therefore cannot change a task's model assignment by reading a
-- newer local file. Scripted runs leave both fields NULL.
ALTER TABLE runs ADD COLUMN routing_config jsonb;
ALTER TABLE runs ADD COLUMN routing_hash text;
ALTER TABLE runs ADD CONSTRAINT runs_routing_snapshot_complete CHECK (
    (routing_config IS NULL) = (routing_hash IS NULL)
);
