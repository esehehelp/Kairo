CREATE INDEX data_objects_listed_idx ON data_objects(created_at,id);
CREATE INDEX data_objects_regenerated_as_idx ON data_objects(regenerated_as) WHERE regenerated_as IS NOT NULL;
CREATE INDEX events_fetch_dropped_idx ON coordination_events(created_at) WHERE event_type='fetch_dropped';
CREATE INDEX events_data_dropped_idx ON coordination_events(aggregate_id,sequence) WHERE event_type='data_dropped';
