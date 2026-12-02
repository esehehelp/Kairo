ALTER TABLE execution_requests ADD COLUMN replanned_at TEXT;
UPDATE execution_requests e SET replanned_at=(SELECT MAX(c.created_at) FROM coordination_events c WHERE c.event_type='execution_replanned' AND c.aggregate_type='execution' AND c.aggregate_id=e.id)
WHERE e.node_from_inputs AND e.state='waiting';
