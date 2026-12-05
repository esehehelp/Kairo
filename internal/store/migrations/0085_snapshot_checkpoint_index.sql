CREATE INDEX data_objects_checkpoint_idx ON data_objects(checkpoint_command_id) WHERE checkpoint_command_id IS NOT NULL;
