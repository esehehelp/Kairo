ALTER TABLE attempt_scratch DROP CONSTRAINT attempt_scratch_state_check;
ALTER TABLE attempt_scratch ADD CONSTRAINT attempt_scratch_state_check CHECK(state IN('active','kept','deleted','missing','deleting'));
