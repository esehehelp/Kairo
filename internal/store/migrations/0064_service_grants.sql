CREATE TABLE service_grants(
 token_hash TEXT PRIMARY KEY,
 attempt_id TEXT NOT NULL REFERENCES attempts(id),
 node_id TEXT NOT NULL,
 host_port INTEGER NOT NULL,
 expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX service_grants_expires_idx ON service_grants(expires_at);
