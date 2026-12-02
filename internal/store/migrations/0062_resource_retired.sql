ALTER TABLE resource_instances DROP CONSTRAINT resource_instances_admin_state_check;
ALTER TABLE resource_instances ADD CONSTRAINT resource_instances_admin_state_check CHECK(admin_state IN('enabled','disabled','quarantined','retired'));
