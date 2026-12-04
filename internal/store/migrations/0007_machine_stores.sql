CREATE TABLE machine_stores(
 id TEXT PRIMARY KEY,
 node_id TEXT NOT NULL,
 executor_id TEXT,
 class TEXT NOT NULL CHECK(class IN('durable','volatile')),
 declaration_json TEXT NOT NULL,
 declared_at TEXT NOT NULL
);
CREATE INDEX machine_stores_node_idx ON machine_stores(node_id);
