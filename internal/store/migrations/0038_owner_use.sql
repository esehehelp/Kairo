ALTER TABLE external_claims DROP CONSTRAINT external_claims_claim_kind_check;
ALTER TABLE external_claims ADD CONSTRAINT external_claims_claim_kind_check CHECK(claim_kind IN('external_process','unattributed_activity','owner_use'));
ALTER TABLE commands DROP CONSTRAINT commands_origin_check;
ALTER TABLE commands ADD CONSTRAINT commands_origin_check
 CHECK(origin IN('scope_pause','priority_preemption','node_quarantine','operator_checkpoint','data_protection','owner_use'));
