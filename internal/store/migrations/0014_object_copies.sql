CREATE TABLE object_copies(
 object_id TEXT NOT NULL REFERENCES data_objects(id),
 store_id TEXT NOT NULL,
 executor_id TEXT NOT NULL,
 root TEXT NOT NULL,
 month TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN('copying','verified')),
 path TEXT,
 manifest_path TEXT,
 token_hash TEXT,
 token_expires_at TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 verified_at TEXT,
 PRIMARY KEY(object_id,store_id)
);
CREATE INDEX object_copies_executor_idx ON object_copies(executor_id,state);
