ALTER TABLE data_objects ADD COLUMN transfer_state TEXT CHECK(transfer_state IN('packing','packed','dropping'));
