CREATE TABLE node_declarations(
	node_id TEXT PRIMARY KEY REFERENCES nodes(id),
	declaration_json TEXT,
	declaration_hash TEXT,
	file_hash TEXT NOT NULL,
	read_error TEXT,
	received_at TEXT NOT NULL,
	applied_hash TEXT,
	applied_at TEXT,
	problem TEXT,
	checked_at TEXT
);
