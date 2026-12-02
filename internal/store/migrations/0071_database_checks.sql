CREATE TABLE database_checks(
 id BIGSERIAL PRIMARY KEY,
 node_id TEXT NOT NULL,
 checked_at TEXT NOT NULL,
 amcheck_ok BOOLEAN NOT NULL,
 amcheck TEXT NOT NULL,
 scan_error TEXT,
 files INTEGER NOT NULL,
 zero_pages_json TEXT NOT NULL,
 latent_json TEXT NOT NULL,
 created_at TEXT NOT NULL
);
CREATE TABLE control_alerts(
 kind TEXT NOT NULL,
 subject TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 since TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 PRIMARY KEY(kind,subject)
);
