ALTER TABLE gang_placements ADD COLUMN stopped_reason TEXT;
ALTER TABLE commands ADD COLUMN fanned_from TEXT;
CREATE INDEX commands_fanned_from_idx ON commands(fanned_from) WHERE fanned_from IS NOT NULL;
