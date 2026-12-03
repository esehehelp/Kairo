CREATE TABLE disk_health(
 node_id TEXT NOT NULL,
 disk TEXT NOT NULL,
 model TEXT NOT NULL DEFAULT '',
 media_errors BIGINT,
 reallocated BIGINT,
 uncorrectable BIGINT,
 first_seen TEXT NOT NULL,
 PRIMARY KEY(node_id,disk)
);
