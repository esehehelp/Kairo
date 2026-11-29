-- raw_placements.kept_at: when a raw file ordered evicted was kept (an attempt still reads it, issue #48): it is not
-- ordered again for evictRetryAfter, so the next eviction round goes on to others.
ALTER TABLE raw_placements ADD COLUMN kept_at TEXT;
