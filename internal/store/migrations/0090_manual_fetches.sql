CREATE TABLE manual_fetches(
 object_id TEXT NOT NULL REFERENCES data_objects(id),
 node_id TEXT NOT NULL,
 until TEXT NOT NULL,
 created_at TEXT NOT NULL,
 PRIMARY KEY(object_id,node_id)
);
