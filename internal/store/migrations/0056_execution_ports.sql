-- The ports an execution's container publishes on its node's loopback (ports.go, issue #56): JSON
-- [{"container":8080,"host":8180}], NULL for none.
ALTER TABLE execution_requests ADD COLUMN ports_json TEXT;
