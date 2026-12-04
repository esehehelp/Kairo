ALTER TABLE fabric_nodes ADD COLUMN probe_port INTEGER;
CREATE TABLE fabric_links(
 src_node TEXT NOT NULL REFERENCES nodes(id),
 dst_node TEXT NOT NULL REFERENCES nodes(id),
 path TEXT NOT NULL CHECK(path IN('direct','relay')),
 endpoint TEXT NOT NULL DEFAULT '',
 handshake_at TEXT,
 rtt_ms DOUBLE PRECISION,
 rtt_at TEXT,
 bytes_per_second DOUBLE PRECISION,
 bandwidth_at TEXT,
 updated_at TEXT NOT NULL,
 PRIMARY KEY(src_node, dst_node)
);
