ALTER TABLE yield_terminations ADD COLUMN cause TEXT NOT NULL DEFAULT '';
UPDATE yield_terminations SET cause='room' WHERE reason LIKE 'room for %';
UPDATE yield_terminations SET cause='memory_pressure' WHERE reason LIKE 'node % has had less RAM available than the %';
UPDATE yield_terminations SET cause='owner_use' WHERE reason LIKE 'its owner uses %';
UPDATE yield_terminations SET cause='pause' WHERE reason LIKE 'scope % paused';
