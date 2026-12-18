CREATE TABLE fabric_data_links(
 node_id TEXT NOT NULL REFERENCES nodes(id),
 peer TEXT NOT NULL,
 facts_json TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 PRIMARY KEY(node_id,peer)
);
