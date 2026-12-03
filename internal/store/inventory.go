package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"kairo/internal/id"
	"kairo/internal/store/dbtx"
)

func validJSON(value json.RawMessage) string {
	if len(value) == 0 || !json.Valid(value) {
		return "{}"
	}
	return string(value)
}

func (s *Store) UpsertNode(ctx context.Context, n Node) error {
	if n.ID == "" || n.Name == "" || n.OS == "" || n.Architecture == "" {
		return errors.New("node id, name, os, and architecture are required")
	}
	t := now()
	_, err := s.exec(ctx, `INSERT INTO nodes(id,name,os,architecture,attributes_json,enabled,created_at,updated_at,booted_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(id) DO UPDATE SET name=excluded.name,os=excluded.os,architecture=excluded.architecture,attributes_json=excluded.attributes_json,enabled=excluded.enabled,updated_at=excluded.updated_at,booted_at=COALESCE(excluded.booted_at,nodes.booted_at)`, n.ID, n.Name, n.OS, n.Architecture, validJSON(n.Attributes), n.Enabled, t, t, n.BootedAt)
	return err
}
func (s *Store) UpsertExecutor(ctx context.Context, e Executor) error {
	if e.ID == "" || e.NodeID == "" || e.Kind == "" {
		return errors.New("executor id, node id, and kind are required")
	}
	t := now()
	// An executor never moves to another node: a node agent cannot take over
	// another node's executor (and with it, that node's attempts).
	result, err := s.exec(ctx, `INSERT INTO executors(id,node_id,kind,attributes_json,enabled,last_seen_at,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,attributes_json=excluded.attributes_json,enabled=excluded.enabled,last_seen_at=excluded.last_seen_at,updated_at=excluded.updated_at WHERE executors.node_id=excluded.node_id`, e.ID, e.NodeID, e.Kind, validJSON(e.Attributes), e.Enabled, e.LastSeenAt, t, t)
	return ownedUpsert(result, err, "executor", e.ID)
}
func (s *Store) UpsertProvider(ctx context.Context, providerID, nodeID, kind string, config json.RawMessage) error {
	t := now()
	result, err := s.exec(ctx, `INSERT INTO resource_providers(id,node_id,kind,config_json,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,config_json=excluded.config_json,updated_at=excluded.updated_at WHERE resource_providers.node_id=excluded.node_id`, providerID, nodeID, kind, validJSON(config), t, t)
	return ownedUpsert(result, err, "provider", providerID)
}

// upsertResourceTx inserts or refreshes a resource; a resource never moves to
// another node or provider.
func upsertResourceTx(ctx context.Context, tx *sql.Tx, r ResourceInstance, t string) error {
	result, err := tx.ExecContext(ctx, `INSERT INTO resource_instances(id,node_id,provider_id,kind,stable_identity,binding_json,attributes_json,admin_state,quarantine_reason,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,stable_identity=excluded.stable_identity,binding_json=excluded.binding_json,attributes_json=excluded.attributes_json,updated_at=excluded.updated_at WHERE resource_instances.node_id=excluded.node_id AND resource_instances.provider_id=excluded.provider_id`, r.ID, r.NodeID, r.ProviderID, r.Kind, r.StableIdentity, validJSON(r.Binding), validJSON(r.Attributes), r.AdminState, r.QuarantineReason, t, t)
	return ownedUpsert(result, err, "resource", r.ID)
}

// ownedUpsert turns an upsert whose ownership guard matched nothing into
// ErrOwnershipConflict.
func ownedUpsert(result sql.Result, err error, kind, key string) error {
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: %s %s", ErrOwnershipConflict, kind, key)
	}
	return nil
}
func (s *Store) UpsertResourceInstance(ctx context.Context, r ResourceInstance) error {
	if r.ID == "" || r.NodeID == "" || r.ProviderID == "" || r.Kind == "" || r.StableIdentity == "" {
		return errors.New("resource identity fields are required")
	}
	if r.AdminState == "" {
		r.AdminState = "enabled"
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = upsertResourceTx(ctx, tx, r, now()); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) RecordObservation(ctx context.Context, o Observation) error {
	if o.ResourceID == "" || o.ObservedAt == "" || o.ValidUntil == "" {
		return errors.New("resource_id, observed_at, and valid_until are required")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = recordObservationTx(ctx, tx, s.thermalPolicy(), o); err != nil {
		return err
	}
	return tx.Commit()
}

// recordObservationTx keeps o in the resource's history and, unless it was
// measured before the resource's newest observation (one delivered late),
// makes it the current one and lets it mark a disk hot or cooled: every
// reader takes the last observation recorded as the resource's state, and a
// late one would put an older measure (a cool temperature, more free
// bytes) over a newer one.
func recordObservationTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, o Observation) error {
	if err := recordHistoryTx(ctx, tx, o); err != nil {
		return err
	}
	var late bool
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT (observed_at)::timestamptz>($2)::timestamptz FROM resource_observations
		WHERE resource_id=$1 ORDER BY id DESC LIMIT 1),false)`, o.ResourceID, o.ObservedAt).Scan(&late); err != nil {
		return err
	}
	if late {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO resource_observations(resource_id,observed_at,valid_until,total_bytes,free_bytes,utilization,temperature_c,evidence_json) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, o.ResourceID, o.ObservedAt, o.ValidUntil, o.TotalBytes, o.FreeBytes, o.Utilization, o.TemperatureC, validJSON(o.Evidence)); err != nil {
		return err
	}
	if err := diskHealthTx(ctx, tx, o); err != nil {
		return err
	}
	return diskThermalTx(ctx, tx, p, o)
}

// ApplyObservationBatch persists one provider poll and only clears a known
// claim when the same fresh poll observed that resource without that claim.
// A provider only reports resources of its own node, and observations and
// claims only for its own resources. A GPU it reports that is not declared for
// its node is left out, with its observations and claims, and recorded in
// undeclared_gpus; the rest of the poll still applies. A shared GPU's row on a
// node other than the first is an alias (registerGPUTx): the poll's
// observations and claims of it are filed under the alias, and its claims of
// activity without a process this node sees are dropped while another node's
// row of the device is leased - that node's processes, which this one cannot
// see (they are that lease's own). A process claim that is the lease holder's
// own work (leaseHoldersProcessTx) is not recorded. An observation's device
// sample is recorded for the device (recordDeviceSampleTx).
func (s *Store) ApplyObservationBatch(ctx context.Context, providerID string, resources []ResourceInstance, observations []Observation, claims []ExternalClaim) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var providerNode, providerKind string
	if err = tx.QueryRowContext(ctx, `SELECT node_id,kind FROM resource_providers WHERE id=$1`, providerID).Scan(&providerNode, &providerKind); errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: provider %s", ErrNotFound, providerID)
	} else if err != nil {
		return err
	}
	owned := map[string]bool{}
	ownedByProvider := func(resourceID string) error {
		if owned[resourceID] {
			return nil
		}
		var provider string
		if err := tx.QueryRowContext(ctx, `SELECT provider_id FROM resource_instances WHERE id=$1`, resourceID).Scan(&provider); errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: resource %s", ErrNotFound, resourceID)
		} else if err != nil {
			return err
		}
		if provider != providerID {
			return fmt.Errorf("%w: resource %s belongs to provider %s", ErrOwnershipConflict, resourceID, provider)
		}
		owned[resourceID] = true
		return nil
	}
	t := now()
	undeclared := map[string]bool{}
	alias := map[string]string{} // the provider's id of a shared GPU -> its row on this node
	var undeclaredUUIDs []string
	for _, resource := range resources {
		if resource.ID == "" || resource.NodeID == "" || resource.ProviderID == "" || resource.Kind == "" || resource.StableIdentity == "" {
			return errors.New("resource identity fields are required")
		}
		if resource.ProviderID != providerID {
			return fmt.Errorf("resource %s belongs to provider %s, not observation provider %s", resource.ID, resource.ProviderID, providerID)
		}
		if resource.NodeID != providerNode {
			return fmt.Errorf("%w: resource %s reported for node %s by a provider of node %s", ErrOwnershipConflict, resource.ID, resource.NodeID, providerNode)
		}
		if resource.AdminState == "" {
			resource.AdminState = "enabled"
		}
		if resource.Kind == "gpu" {
			stored, register, err := registerGPUTx(ctx, tx, resource, providerNode, t)
			if err != nil {
				return err
			}
			if !register {
				undeclared[resource.ID] = true
				undeclaredUUIDs = append(undeclaredUUIDs, resource.StableIdentity)
				continue
			}
			if stored != resource.ID {
				alias[resource.ID] = stored
				resource.ID = stored
			}
		}
		if err = upsertResourceTx(ctx, tx, resource, t); err != nil {
			return err
		}
		owned[resource.ID] = true
	}
	if err = recordUndeclaredGPUsTx(ctx, tx, providerID, providerNode, undeclaredUUIDs, t); err != nil {
		return err
	}
	for _, observation := range observations {
		if observation.ResourceID == "" || observation.ObservedAt == "" || observation.ValidUntil == "" {
			return errors.New("resource_id, observed_at, and valid_until are required")
		}
		if undeclared[observation.ResourceID] {
			continue
		}
		if stored, ok := alias[observation.ResourceID]; ok {
			observation.ResourceID = stored
		}
		if err = ownedByProvider(observation.ResourceID); err != nil {
			return err
		}
		if err = recordObservationTx(ctx, tx, s.thermalPolicy(), observation); err != nil {
			return err
		}
		if observation.Device != nil {
			if err = recordDeviceSampleTx(ctx, tx, observation.ResourceID, observation.ObservedAt, observation.ValidUntil, *observation.Device); err != nil {
				return err
			}
		}
	}
	if providerKind == "filesystem" {
		reported := []string{}
		for _, resource := range resources {
			if resource.Kind == "disk" {
				reported = append(reported, resource.ID)
			}
		}
		for _, observation := range observations {
			reported = append(reported, observation.ResourceID)
		}
		if err = settleReportedDisksTx(ctx, tx, s.thermalPolicy(), providerID, reported, t); err != nil {
			return err
		}
	}
	seen := map[string]bool{}
	for _, claim := range claims {
		if claim.ID == "" {
			claim.ID = id.New("clm")
		}
		if claim.ResourceID == "" || claim.ClaimKind == "" {
			return errors.New("claim resource and kind are required")
		}
		if undeclared[claim.ResourceID] {
			continue
		}
		if stored, ok := alias[claim.ResourceID]; ok {
			claim.ID += "@" + providerNode // (the first node's provider names its claim the same)
			claim.ResourceID = stored
		}
		if err = ownedByProvider(claim.ResourceID); err != nil {
			return err
		}
		if claim.ClaimKind == "unattributed_activity" {
			// memory on a GPU another node of the machine leases is that
			// lease's work while it may run; once the lease is being released
			// (or stale), what still holds the memory is not explained by it
			var elsewhere int
			if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_instances self JOIN resource_instances sib ON sib.kind='gpu' AND sib.stable_identity=self.stable_identity AND sib.id<>self.id
				JOIN lease_items li ON li.resource_id=sib.id JOIN leases l ON l.id=li.lease_id
				WHERE self.id=$1 AND self.kind='gpu' AND l.state IN('reserved','prepared','active','revocation_requested')`, claim.ResourceID).Scan(&elsewhere); err != nil {
				return err
			}
			if elsewhere > 0 {
				continue
			}
			// what the wslc VM holds (Windows: none of its processes shows)
			// is the work of the attempt running on the GPU, while one runs
			// there; once its lease is being released, or with none, it is
			// what was left running there, or not Kairo's
			if vmExplains(claim.Evidence) {
				var live bool
				if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lease_items li JOIN leases l ON l.id=li.lease_id
					WHERE li.resource_id=$1 AND l.state IN('active','revocation_requested'))`, claim.ResourceID).Scan(&live); err != nil {
					return err
				}
				if live {
					continue
				}
			}
		}
		if claim.ClaimKind == "external_process" && claim.ProcessIdentity != nil {
			var holders bool
			if holders, err = leaseHoldersProcessTx(ctx, tx, claim); err != nil {
				return err
			}
			if holders {
				continue
			}
		}
		if claim.FirstObservedAt == "" {
			claim.FirstObservedAt = t
		}
		if claim.LastObservedAt == "" {
			claim.LastObservedAt = t
		}
		// A claim id already held by another resource's claim is not this
		// provider's to renew (or to bring back once cleared): left as it is.
		var result sql.Result
		result, err = tx.ExecContext(ctx, `INSERT INTO external_claims(id,resource_id,claim_kind,process_identity,evidence_json,first_observed_at,last_observed_at) VALUES($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT(id) DO UPDATE SET evidence_json=excluded.evidence_json,last_observed_at=excluded.last_observed_at,
			first_observed_at=CASE WHEN external_claims.cleared_at IS NOT NULL THEN excluded.first_observed_at ELSE external_claims.first_observed_at END,
			cleared_at=NULL WHERE external_claims.resource_id=excluded.resource_id`,
			claim.ID, claim.ResourceID, claim.ClaimKind, claim.ProcessIdentity, validJSON(claim.Evidence), claim.FirstObservedAt, claim.LastObservedAt)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			continue
		}
		seen[claim.ID] = true
	}
	observed := map[string]bool{}
	for _, o := range observations {
		if stored, ok := alias[o.ResourceID]; ok {
			observed[stored] = true
			continue
		}
		observed[o.ResourceID] = !undeclared[o.ResourceID]
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.id,c.resource_id,c.claim_kind,c.last_observed_at FROM external_claims c JOIN resource_instances r ON r.id=c.resource_id WHERE r.provider_id=$1 AND c.cleared_at IS NULL`, providerID)
	if err != nil {
		return err
	}
	type active struct{ id, resource, kind, last string }
	var activeClaims []active
	for rows.Next() {
		var c active
		if err := rows.Scan(&c.id, &c.resource, &c.kind, &c.last); err != nil {
			rows.Close()
			return err
		}
		activeClaims = append(activeClaims, c)
	}
	rows.Close()
	now := time.Now().UTC()
	for _, claim := range activeClaims {
		// an owner's use holds for a while after it was last seen, and one
		// set by hand is not a provider's to end (owneruse.go)
		if claim.kind == ClaimOwnerUse && !ownerUseClearable(claim.id, claim.last, now) {
			continue
		}
		if observed[claim.resource] && !seen[claim.id] {
			if _, err := tx.ExecContext(ctx, `UPDATE external_claims SET cleared_at=$1 WHERE id=$2 AND cleared_at IS NULL`, t, claim.id); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

type settledDisk struct {
	id, node, filesystem string
	hot                  bool
}

func settleReportedDisksTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, providerID string, reported []string, t string) error {
	var returned, retired []settledDisk
	err := eachRow(ctx, tx, `UPDATE resource_instances SET admin_state='enabled',updated_at=$1
		WHERE provider_id=$2 AND kind='disk' AND admin_state='retired' AND id=ANY($3::text[]) RETURNING id,node_id,stable_identity`,
		[]any{t, providerID, reported}, func(rows *sql.Rows) error {
			var d settledDisk
			if err := rows.Scan(&d.id, &d.node, &d.filesystem); err != nil {
				return err
			}
			returned = append(returned, d)
			return nil
		})
	if err != nil {
		return err
	}
	err = eachRow(ctx, tx, `UPDATE resource_instances r SET admin_state='retired',hot_since=NULL,updated_at=$1
		FROM resource_instances old WHERE old.id=r.id AND r.provider_id=$2 AND r.kind='disk' AND r.admin_state='enabled' AND NOT (r.id=ANY($3::text[]))
		AND NOT EXISTS(SELECT 1 FROM lease_items li JOIN leases l ON l.id=li.lease_id WHERE li.resource_id=r.id AND l.state IN `+liveLeaseStates+`)
		RETURNING r.id,r.node_id,r.stable_identity,old.hot_since IS NOT NULL`,
		[]any{t, providerID, reported}, func(rows *sql.Rows) error {
			var d settledDisk
			if err := rows.Scan(&d.id, &d.node, &d.filesystem, &d.hot); err != nil {
				return err
			}
			retired = append(retired, d)
			return nil
		})
	if err != nil {
		return err
	}
	var hotNodes []string
	for _, d := range retired {
		if d.hot && !slices.Contains(hotNodes, d.node) {
			hotNodes = append(hotNodes, d.node)
		}
		if err = appendCoordinationEventTx(ctx, tx, "resource_retired", nil, "resource", d.id, nil, map[string]any{"node_id": d.node, "filesystem": d.filesystem, "provider_id": providerID, "reason": "its provider no longer reports it"}); err != nil {
			return err
		}
	}
	for _, d := range returned {
		if err = appendCoordinationEventTx(ctx, tx, "resource_returned", nil, "resource", d.id, nil, map[string]any{"node_id": d.node, "filesystem": d.filesystem, "provider_id": providerID}); err != nil {
			return err
		}
	}
	for _, node := range hotNodes {
		if err = hostThermalTx(ctx, tx, p, node); err != nil {
			return err
		}
	}
	return nil
}

// leaseHoldersProcessTx reports whether the process of an external_process
// claim is the work of the attempt holding the claimed device (any row of it):
// a registered process of that attempt, a descendant of one (claim.Ancestors),
// or a process carrying its KAIRO_ATTEMPT_ID (claim.AttemptID, which force
// stop trusts as well). Only a live attempt (running or quiescing, with a
// registered process not exited, on an active or releasing lease) has work:
// a descendant that outlives the attempt's registered processes is a claim
// again, and the lease is not released while it runs. Anything else, a
// process of another attempt included, stays a claim.
func leaseHoldersProcessTx(ctx context.Context, tx *sql.Tx, claim ExternalClaim) (bool, error) {
	identities := append([]string{*claim.ProcessIdentity}, claim.Ancestors...)
	var holders bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM leases l JOIN lease_items li ON li.lease_id=l.id JOIN attempts a ON a.id=l.attempt_id
		WHERE li.resource_id IN `+sameDevice("$1")+` AND l.state IN('active','releasing') AND a.state IN('running','quiescing')
		AND EXISTS(SELECT 1 FROM attempt_processes ap WHERE ap.attempt_id=a.id AND ap.exited_at IS NULL
			AND (a.id=$2 OR ap.process_identity=ANY($3::text[]))))`, claim.ResourceID, claim.AttemptID, identities).Scan(&holders)
	return holders, err
}

func (s *Store) ObserveClaim(ctx context.Context, c ExternalClaim) error {
	if c.ID == "" {
		c.ID = id.New("clm")
	}
	if c.ResourceID == "" || c.ClaimKind == "" {
		return errors.New("claim resource and kind are required")
	}
	t := now()
	if c.FirstObservedAt == "" {
		c.FirstObservedAt = t
	}
	if c.LastObservedAt == "" {
		c.LastObservedAt = t
	}
	_, err := s.exec(ctx, `INSERT INTO external_claims(id,resource_id,claim_kind,process_identity,evidence_json,first_observed_at,last_observed_at) VALUES($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT(id) DO UPDATE SET evidence_json=excluded.evidence_json,last_observed_at=excluded.last_observed_at,
		first_observed_at=CASE WHEN external_claims.cleared_at IS NOT NULL THEN excluded.first_observed_at ELSE external_claims.first_observed_at END,
		cleared_at=NULL`, c.ID, c.ResourceID, c.ClaimKind, c.ProcessIdentity, validJSON(c.Evidence), c.FirstObservedAt, c.LastObservedAt)
	return err
}
func (s *Store) ClearClaim(ctx context.Context, claimID string) error {
	res, err := s.exec(ctx, `UPDATE external_claims SET cleared_at=$1 WHERE id=$2 AND cleared_at IS NULL`, now(), claimID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
func (s *Store) SetResourceAdminState(ctx context.Context, resourceID, state, reason string) error {
	if state != "enabled" && state != "disabled" && state != "quarantined" {
		return errors.New("invalid resource admin state")
	}
	res, err := s.exec(ctx, `UPDATE resource_instances SET admin_state=$1,quarantine_reason=$2,updated_at=$3 WHERE id=$4`, state, nullable(reason), now(), resourceID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ListResourceStatus(ctx context.Context) ([]ResourceInstance, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.id,r.node_id,r.provider_id,r.kind,r.stable_identity,r.binding_json,r.attributes_json,r.admin_state,r.quarantine_reason,
	 (SELECT observed_at FROM resource_observations o WHERE o.resource_id=r.id ORDER BY id DESC LIMIT 1),
	 (SELECT valid_until FROM resource_observations o WHERE o.resource_id=r.id ORDER BY id DESC LIMIT 1),
	 EXISTS(SELECT 1 FROM lease_items li JOIN leases l ON l.id=li.lease_id WHERE li.resource_id IN `+sameDevice("r.id")+` AND l.state IN('reserved','prepared','active','releasing','stale','revocation_requested')),
	 EXISTS(SELECT 1 FROM external_claims c WHERE c.resource_id IN `+sameDevice("r.id")+` AND c.cleared_at IS NULL),
	 CASE WHEN r.kind='gpu' THEN COALESCE(
			(SELECT d.node_id FROM machine_gpus d WHERE d.uuid=r.stable_identity AND d.node_id=r.node_id),
			(SELECT string_agg(d.node_id,',' ORDER BY d.node_id) FROM machine_gpus d WHERE d.uuid=r.stable_identity)) END,
	 COALESCE((SELECT NOT n.enabled FROM nodes n WHERE n.id=r.node_id),false)
	 FROM resource_instances r ORDER BY r.node_id,r.kind,r.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ResourceInstance
	for rows.Next() {
		var r ResourceInstance
		var binding, attrs string
		var observed, valid sql.NullString
		var leased, claimed bool
		if err := rows.Scan(&r.ID, &r.NodeID, &r.ProviderID, &r.Kind, &r.StableIdentity, &binding, &attrs, &r.AdminState, &r.QuarantineReason, &observed, &valid, &leased, &claimed, &r.DeclaredNodeID, &r.NodeDisabled); err != nil {
			return nil, err
		}
		r.Binding = json.RawMessage(binding)
		r.Attributes = json.RawMessage(attrs)
		r.DerivedState = "unknown"
		if r.AdminState != "enabled" {
			r.DerivedState = r.AdminState
		} else if r.Kind == "gpu" && (r.DeclaredNodeID == nil || *r.DeclaredNodeID != r.NodeID) && !leased {
			// Not schedulable: declared for no node, or moved to another one
			// whose provider has not reported it yet.
			r.DerivedState = "undeclared"
		} else if leased {
			r.DerivedState = "leased"
		} else if claimed {
			r.DerivedState = "conflicted"
		} else if valid.Valid {
			deadline, e := time.Parse(time.RFC3339Nano, valid.String)
			if e == nil && deadline.After(time.Now().UTC()) {
				r.DerivedState = "available"
			} else {
				r.DerivedState = "stale"
			}
		}
		if observed.Valid {
			stamp, e := time.Parse(time.RFC3339Nano, observed.String)
			if e == nil {
				age := time.Since(stamp).Seconds()
				r.ObservationAgeSeconds = &age
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *Store) ListClaims(ctx context.Context) ([]ExternalClaim, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,resource_id,claim_kind,process_identity,evidence_json,first_observed_at,last_observed_at,cleared_at FROM external_claims WHERE cleared_at IS NULL ORDER BY first_observed_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ExternalClaim
	for rows.Next() {
		var c ExternalClaim
		var evidence string
		if err := rows.Scan(&c.ID, &c.ResourceID, &c.ClaimKind, &c.ProcessIdentity, &evidence, &c.FirstObservedAt, &c.LastObservedAt, &c.ClearedAt); err != nil {
			return nil, err
		}
		c.Evidence = json.RawMessage(evidence)
		out = append(out, c)
	}
	return out, rows.Err()
}

func validateEpochTx(ctx context.Context, tx *sql.Tx, attemptID, leaseID string, epoch int64) error {
	return dbtx.ValidateEpoch(ctx, tx, attemptID, leaseID, epoch)
}

// ReconcileResource releases stale coordination only after provider
// evidence taken since the lease went stale covers every resource in the
// lease, nothing of its attempt is seen on them, and no registered process
// remains. Lease expiry alone is intentionally insufficient. A claim that is
// not the attempt's (another program's process, unattributed activity) does
// not hold the lease: the claim keeps the device from being placed on by
// itself (issue #20). The operator confirms the attempt's processes are
// absent, unless the attempt never started its command or its node rebooted.
func (s *Store) ReconcileResource(ctx context.Context, resourceID string, confirmProcessAbsent ...bool) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	leases, err := staleLeasesTx(ctx, tx, `SELECT DISTINCT l.id,l.attempt_id,l.coordination_epoch FROM leases l JOIN lease_items li ON li.lease_id=l.id WHERE li.resource_id=$1 AND l.state='stale'`, resourceID)
	if err != nil {
		return err
	}
	if len(leases) == 0 {
		return ErrNotFound
	}
	confirmed := len(confirmProcessAbsent) > 0 && confirmProcessAbsent[0]
	for _, x := range leases {
		if err = reconcileStaleLeaseTx(ctx, tx, x, confirmed, map[string]any{"resource_id": resourceID}); err != nil {
			return err
		}
	}
	if err = clearReleasedLeaseSettingsTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

const attemptNodeJoins = ` LEFT JOIN executors e ON e.id=a.executor_id LEFT JOIN nodes n ON n.id=e.node_id`

// The shim waits for activation (a pid) before starting the command. A boot
// after activation also proves absence, with a margin for timing uncertainty.
const attemptCannotRunReason = `CASE
	WHEN a.pid IS NULL AND NOT EXISTS(SELECT 1 FROM attempt_processes ap WHERE ap.attempt_id=a.id) THEN 'never started'
	WHEN n.booted_at::timestamptz > a.started_at::timestamptz + interval '2 minutes' THEN 'node rebooted since it started'
	END`

const safeStaleLeases = `SELECT l.id,l.attempt_id,l.coordination_epoch FROM leases l LEFT JOIN attempts a ON a.id=l.attempt_id` + attemptNodeJoins + `
	WHERE l.state='stale' AND (l.attempt_id IS NULL OR (` + attemptCannotRunReason + `) IS NOT NULL)
	ORDER BY l.id`

// ReconcileSafeStaleLeases releases stale leases that cannot still have
// processes, once each resource is observed after the lease went stale with
// nothing of the attempt on it. It returns how many it released.
func (s *Store) ReconcileSafeStaleLeases(ctx context.Context) (int, error) {
	// looked for first without the decision lock: there are seldom any
	var some bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(`+safeStaleLeases+`)`).Scan(&some); err != nil || !some {
		return 0, err
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	leases, err := staleLeasesTx(ctx, tx, safeStaleLeases)
	if err != nil {
		return 0, err
	}
	released := 0
	for _, x := range leases {
		err = reconcileStaleLeaseTx(ctx, tx, x, false, map[string]any{"by": "daemon"})
		if errors.Is(err, errNotReconciled) {
			continue
		}
		if err != nil {
			return 0, err
		}
		released++
	}
	if released == 0 {
		return 0, nil
	}
	if err = clearReleasedLeaseSettingsTx(ctx, tx); err != nil {
		return 0, err
	}
	return released, tx.Commit()
}

// staleLease is a stale lease to reconcile.
type staleLease struct {
	lease   string
	attempt sql.NullString
	epoch   int64
}

func staleLeasesTx(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]staleLease, error) {
	var leases []staleLease
	err := eachRow(ctx, tx, query, args, func(rows *sql.Rows) error {
		var x staleLease
		if err := rows.Scan(&x.lease, &x.attempt, &x.epoch); err != nil {
			return err
		}
		leases = append(leases, x)
		return nil
	})
	return leases, err
}

// errNotReconciled: a stale lease that may not be released yet.
var errNotReconciled = errors.New("stale lease not reconciled")

func attemptCannotRunTx(ctx context.Context, tx *sql.Tx, attemptID string) (sql.NullString, error) {
	var reason sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT `+attemptCannotRunReason+` FROM attempts a`+attemptNodeJoins+` WHERE a.id=$1`, attemptID).Scan(&reason)
	return reason, err
}

// reconcileStaleLeaseTx releases stale lease x (ReconcileResource), or says
// why not (errNotReconciled); detail goes into its event.
func reconcileStaleLeaseTx(ctx context.Context, tx *sql.Tx, x staleLease, confirmed bool, detail map[string]any) error {
	t := now()
	var unobserved int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_items li JOIN leases l ON l.id=li.lease_id LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=li.resource_id ORDER BY id DESC LIMIT 1) WHERE li.lease_id=$1 AND li.resource_id IS NOT NULL AND (o.id IS NULL OR (o.valid_until)::timestamptz<=($2)::timestamptz OR (o.observed_at)::timestamptz<=(l.stale_at)::timestamptz)`, x.lease, t).Scan(&unobserved); err != nil {
		return err
	}
	if unobserved > 0 {
		return fmt.Errorf("%w: stale lease %s still lacks fresh observations of its resources taken after it went stale", errNotReconciled, x.lease)
	}
	if x.attempt.Valid {
		// a process of the attempt still on its device: by the
		// KAIRO_ATTEMPT_ID it carries, or as one of its registered
		// processes
		var seen int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_items li JOIN external_claims c ON c.resource_id IN `+sameDevice("li.resource_id")+`
			WHERE li.lease_id=$1 AND c.cleared_at IS NULL AND (c.evidence_json::jsonb->>'attempt_id'=$2
			OR c.process_identity IN (SELECT process_identity FROM attempt_processes WHERE attempt_id=$2))`, x.lease, x.attempt.String).Scan(&seen); err != nil {
			return err
		}
		if seen > 0 {
			return fmt.Errorf("%w: stale lease %s: a process of attempt %s is still seen on its resources", errNotReconciled, x.lease, x.attempt.String)
		}
		reason, err := attemptCannotRunTx(ctx, tx, x.attempt.String)
		if err != nil {
			return err
		}
		if reason.Valid {
			detail["reason"] = reason.String
		} else if !confirmed {
			return fmt.Errorf("%w: stale attempt %s requires explicit process-absence confirmation", errNotReconciled, x.attempt.String)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE attempt_processes SET exited_at=$1,last_seen_at=$2 WHERE attempt_id=$3 AND exited_at IS NULL`, t, t, x.attempt.String); err != nil {
			return err
		}
	} else {
		detail["reason"] = "no attempt"
	}
	if _, err := tx.ExecContext(ctx, `UPDATE leases SET state='released',released_at=$1 WHERE id=$2 AND state='stale'`, t, x.lease); err != nil {
		return err
	}
	var executionID, projectID string
	if x.attempt.Valid {
		if _, err := tx.ExecContext(ctx, `UPDATE attempts SET state='quiesced',quiesced_at=$1,exited_at=COALESCE(exited_at,$2) WHERE id=$3 AND state='lost'`, t, t, x.attempt.String); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, `SELECT execution_id FROM attempts WHERE id=$1`, x.attempt.String).Scan(&executionID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE pause_targets SET state='quiesced',blocker_reason=NULL,updated_at=$1 WHERE execution_id=$2 AND attempt_id=$3`, t, executionID, x.attempt.String); err != nil {
			return err
		}
	} else if err := tx.QueryRowContext(ctx, `SELECT execution_id FROM leases WHERE id=$1`, x.lease).Scan(&executionID); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, executionID).Scan(&projectID); err != nil {
		return err
	}
	detail["execution_id"] = executionID
	return appendCoordinationEventTx(ctx, tx, "stale_lease_reconciled", &projectID, "lease", x.lease, &x.epoch, detail)
}

// vmExplains: an unattributed_activity claim the wslc VM's memory explains
// (its evidence's kairo_vm_explains; provider: KairoVRAM).
func vmExplains(evidence json.RawMessage) bool {
	var e struct {
		Explains bool `json:"kairo_vm_explains"`
	}
	return json.Unmarshal(evidence, &e) == nil && e.Explains
}
