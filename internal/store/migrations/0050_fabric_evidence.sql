ALTER TABLE fabric_nodes ADD COLUMN metered BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE execution_gangs ADD COLUMN max_rtt_ms DOUBLE PRECISION;
ALTER TABLE execution_gangs ADD COLUMN min_bytes_per_second DOUBLE PRECISION;
ALTER TABLE execution_gangs ADD COLUMN metered BOOLEAN NOT NULL DEFAULT FALSE;
CREATE TABLE fabric_measure_requests(
 src_node TEXT NOT NULL REFERENCES nodes(id),
 dst_node TEXT NOT NULL REFERENCES nodes(id),
 requested_at TEXT NOT NULL,
 PRIMARY KEY(src_node, dst_node)
);
