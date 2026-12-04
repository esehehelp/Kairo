CREATE TABLE fabric_nodes(
 node_id TEXT PRIMARY KEY REFERENCES nodes(id),
 address TEXT NOT NULL UNIQUE,
 public_key TEXT,
 listen_port INTEGER,
 endpoints_json TEXT NOT NULL DEFAULT '[]',
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
