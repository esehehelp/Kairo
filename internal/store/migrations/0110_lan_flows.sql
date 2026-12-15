CREATE TABLE lan_flows(attempt_id TEXT NOT NULL, direction TEXT NOT NULL, peer TEXT NOT NULL, port INTEGER NOT NULL, node_id TEXT NOT NULL, label TEXT NOT NULL DEFAULT '', packets BIGINT NOT NULL DEFAULT 0, bytes BIGINT NOT NULL DEFAULT 0, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, PRIMARY KEY(attempt_id,direction,peer,port));
CREATE INDEX lan_flows_last ON lan_flows(last_seen);
