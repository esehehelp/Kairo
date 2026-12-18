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
	var buildAt *string
	if n.Build != nil {
		buildAt = &t
	}
	_, err := s.exec(ctx, `INSERT INTO nodes(id,name,os,architecture,attributes_json,enabled,created_at,updated_at,booted_at,build,build_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(id) DO UPDATE SET name=excluded.name,os=excluded.os,architecture=excluded.architecture,attributes_json=excluded.attributes_json,enabled=excluded.enabled,updated_at=excluded.updated_at,booted_at=COALESCE(excluded.booted_at,nodes.booted_at),
		build=COALESCE(excluded.build,nodes.build),
		build_at=CASE WHEN excluded.build IS NULL OR (excluded.build=nodes.build AND nodes.build_at IS NOT NULL) THEN nodes.build_at ELSE excluded.build_at END`, n.ID, n.Name, n.OS, n.Architecture, validJSON(n.Attributes), n.Enabled, t, t, n.BootedAt, n.Build, buildAt)
	return err
}
func (s *Store) UpsertExecutor(ctx context.Context, e Executor) error {
	if e.ID == "" || e.NodeID == "" || e.Kind == "" {
		return errors.New("executor id, node id, and kind are required")
	}
	t := now()
	result, err := s.exec(ctx, `INSERT INTO executors(id,node_id,kind,attributes_json,enabled,last_seen_at,created_at,updated_at,snapshot_chains,snapshot_landings) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,attributes_json=excluded.attributes_json,enabled=excluded.enabled,last_seen_at=excluded.last_seen_at,updated_at=excluded.updated_at,snapshot_chains=excluded.snapshot_chains,snapshot_landings=excluded.snapshot_landings WHERE executors.node_id=excluded.node_id`, e.ID, e.NodeID, e.Kind, validJSON(e.Attributes), e.Enabled, e.LastSeenAt, t, t, e.SnapshotChains, e.SnapshotLandings)
	return ownedUpsert(result, err, "executor", e.ID)
}
func (s *Store) UpsertProvider(ctx context.Context, providerID, nodeID, kind string, config json.RawMessage) error {
	t := now()
	result, err := s.exec(ctx, `INSERT INTO resource_providers(id,node_id,kind,config_json,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,config_json=excluded.config_json,updated_at=excluded.updated_at WHERE resource_providers.node_id=excluded.node_id`, providerID, nodeID, kind, validJSON(config), t, t)
	return ownedUpsert(result, err, "provider", providerID)
}

func upsertResourceTx(ctx context.Context, tx *sql.Tx, r ResourceInstance, t string) error {
	var same bool
	err := tx.QueryRowContext(ctx, `SELECT node_id=$2 AND provider_id=$3 AND kind=$4 AND stable_identity=$5 AND binding_json=$6 AND attributes_json=$7 FROM resource_instances WHERE id=$1`,
		r.ID, r.NodeID, r.ProviderID, r.Kind, r.StableIdentity, validJSON(r.Binding), validJSON(r.Attributes)).Scan(&same)
	if err == nil && same {
		return nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO resource_instances(id,node_id,provider_id,kind,stable_identity,binding_json,attributes_json,admin_state,quarantine_reason,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,stable_identity=excluded.stable_identity,binding_json=excluded.binding_json,attributes_json=excluded.attributes_json,updated_at=excluded.updated_at WHERE resource_instances.node_id=excluded.node_id AND resource_instances.provider_id=excluded.provider_id`, r.ID, r.NodeID, r.ProviderID, r.Kind, r.StableIdentity, validJSON(r.Binding), validJSON(r.Attributes), r.AdminState, r.QuarantineReason, t, t)
	return ownedUpsert(result, err, "resource", r.ID)
}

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

func recordObservationTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, o Observation) error {
	if err := observationStateTx(ctx, tx, p, o); err != nil {
		return err
	}
	return observationSeriesTx(ctx, tx, o)
}

func observationLateTx(ctx context.Context, tx *sql.Tx, o Observation) (bool, error) {
	var late bool
	err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT (observed_at)::timestamptz>($2)::timestamptz FROM resource_observations
		WHERE resource_id=$1 ORDER BY id DESC LIMIT 1),false)`, o.ResourceID, o.ObservedAt).Scan(&late)
	return late, err
}

func observationSeriesTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	if err := recordHistoryTx(ctx, tx, o); err != nil {
		return err
	}
	late, err := observationLateTx(ctx, tx, o)
	if err != nil || late {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO resource_observations(resource_id,observed_at,valid_until,total_bytes,free_bytes,utilization,temperature_c,evidence_json) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, o.ResourceID, o.ObservedAt, o.ValidUntil, o.TotalBytes, o.FreeBytes, o.Utilization, o.TemperatureC, validJSON(o.Evidence))
	return err
}

func observationStateTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, o Observation) error {
	late, err := observationLateTx(ctx, tx, o)
	if err != nil || late {
		return err
	}
	if err := diskHealthTx(ctx, tx, o); err != nil {
		return err
	}
	if err := gpuThrottleTx(ctx, tx, o); err != nil {
		return err
	}
	return diskThermalTx(ctx, tx, p, o)
}

type observationSeries struct {
	node         string
	undeclared   []string
	observations []Observation
}

func (s *Store) ApplyObservationBatch(ctx context.Context, providerID string, resources []ResourceInstance, observations []Observation, claims []ExternalClaim) error {
	series, err := s.applyObservationState(ctx, providerID, resources, observations, claims)
	if err != nil {
		return err
	}
	tx, err := s.beginUnlockedWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = recordUndeclaredGPUsTx(ctx, tx, providerID, series.node, series.undeclared, now()); err != nil {
		return err
	}
	for _, o := range series.observations {
		if err = observationSeriesTx(ctx, tx, o); err != nil {
			return err
		}
		if o.Device != nil {
			if err = recordDeviceSampleTx(ctx, tx, o.ResourceID, o.ObservedAt, o.ValidUntil, *o.Device); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (s *Store) applyObservationState(ctx context.Context, providerID string, resources []ResourceInstance, observations []Observation, claims []ExternalClaim) (observationSeries, error) {
	read, err := dbtx.BeginReadCommitted(ctx, s.db)
	if err != nil {
		return observationSeries{}, err
	}
	series, err := applyObservationStateTx(ctx, read, s.thermalPolicy(), providerID, resources, observations, claims)
	read.Rollback()
	if err == nil || !dbtx.ReadOnlyRefused(err) {
		return series, err
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return observationSeries{}, err
	}
	defer tx.Rollback()
	if series, err = applyObservationStateTx(ctx, tx, s.thermalPolicy(), providerID, resources, observations, claims); err != nil {
		return series, err
	}
	return series, tx.Commit()
}

func applyObservationStateTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, providerID string, resources []ResourceInstance, observations []Observation, claims []ExternalClaim) (observationSeries, error) {
	var series observationSeries
	var err error
	var providerNode, providerKind string
	if err = tx.QueryRowContext(ctx, `SELECT node_id,kind FROM resource_providers WHERE id=$1`, providerID).Scan(&providerNode, &providerKind); errors.Is(err, sql.ErrNoRows) {
		return series, fmt.Errorf("%w: provider %s", ErrNotFound, providerID)
	} else if err != nil {
		return series, err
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
	alias := map[string]string{}
	var undeclaredUUIDs []string
	for _, resource := range resources {
		if resource.ID == "" || resource.NodeID == "" || resource.ProviderID == "" || resource.Kind == "" || resource.StableIdentity == "" {
			return series, errors.New("resource identity fields are required")
		}
		if resource.ProviderID != providerID {
			return series, fmt.Errorf("resource %s belongs to provider %s, not observation provider %s", resource.ID, resource.ProviderID, providerID)
		}
		if resource.NodeID != providerNode {
			return series, fmt.Errorf("%w: resource %s reported for node %s by a provider of node %s", ErrOwnershipConflict, resource.ID, resource.NodeID, providerNode)
		}
		if resource.AdminState == "" {
			resource.AdminState = "enabled"
		}
		if resource.Kind == "gpu" {
			stored, register, err := registerGPUTx(ctx, tx, resource, providerNode, t)
			if err != nil {
				return series, err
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
			return series, err
		}
		owned[resource.ID] = true
	}
	series.node, series.undeclared = providerNode, undeclaredUUIDs
	for _, observation := range observations {
		if observation.ResourceID == "" || observation.ObservedAt == "" || observation.ValidUntil == "" {
			return series, errors.New("resource_id, observed_at, and valid_until are required")
		}
		if undeclared[observation.ResourceID] {
			continue
		}
		if stored, ok := alias[observation.ResourceID]; ok {
			observation.ResourceID = stored
		}
		if err = ownedByProvider(observation.ResourceID); err != nil {
			return series, err
		}
		if err = observationStateTx(ctx, tx, p, observation); err != nil {
			return series, err
		}
		series.observations = append(series.observations, observation)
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
		if err = settleReportedDisksTx(ctx, tx, p, providerID, reported, t); err != nil {
			return series, err
		}
	}
	seen := map[string]bool{}
	for _, claim := range claims {
		if claim.ID == "" {
			claim.ID = id.New("clm")
		}
		if claim.ResourceID == "" || claim.ClaimKind == "" {
			return series, errors.New("claim resource and kind are required")
		}
		if undeclared[claim.ResourceID] {
			continue
		}
		if stored, ok := alias[claim.ResourceID]; ok {
			claim.ID += "@" + providerNode
			claim.ResourceID = stored
		}
		if err = ownedByProvider(claim.ResourceID); err != nil {
			return series, err
		}
		if claim.ClaimKind == "unattributed_activity" {
			var elsewhere int
			if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_instances self JOIN resource_instances sib ON sib.kind='gpu' AND sib.stable_identity=self.stable_identity AND sib.id<>self.id
				JOIN lease_items li ON li.resource_id=sib.id JOIN leases l ON l.id=li.lease_id
				WHERE self.id=$1 AND self.kind='gpu' AND l.state IN('reserved','prepared','active','revocation_requested')`, claim.ResourceID).Scan(&elsewhere); err != nil {
				return series, err
			}
			if elsewhere > 0 {
				continue
			}
			if vmExplains(claim.Evidence) {
				var live bool
				if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lease_items li JOIN leases l ON l.id=li.lease_id
					WHERE li.resource_id=$1 AND l.state IN('active','revocation_requested'))`, claim.ResourceID).Scan(&live); err != nil {
					return series, err
				}
				if live {
					continue
				}
			}
		}
		if claim.ClaimKind == "external_process" && claim.ProcessIdentity != nil {
			var holders bool
			if holders, err = leaseHoldersProcessTx(ctx, tx, claim); err != nil {
				return series, err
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
		var result sql.Result
		result, err = tx.ExecContext(ctx, `INSERT INTO external_claims(id,resource_id,claim_kind,process_identity,evidence_json,first_observed_at,last_observed_at) VALUES($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT(id) DO UPDATE SET evidence_json=excluded.evidence_json,last_observed_at=excluded.last_observed_at,
			first_observed_at=CASE WHEN external_claims.cleared_at IS NOT NULL THEN excluded.first_observed_at ELSE external_claims.first_observed_at END,
			cleared_at=NULL WHERE external_claims.resource_id=excluded.resource_id`,
			claim.ID, claim.ResourceID, claim.ClaimKind, claim.ProcessIdentity, validJSON(claim.Evidence), claim.FirstObservedAt, claim.LastObservedAt)
		if err != nil {
			return series, err
		}
		if n, err := result.RowsAffected(); err != nil {
			return series, err
		} else if n == 0 {
			continue
		}
		seen[claim.ID] = true
	}
	observed := map[string]bool{}
	for _, o := range observations {
		if ProcessesUnknown(o.Evidence) {
			continue
		}
		if stored, ok := alias[o.ResourceID]; ok {
			observed[stored] = true
			continue
		}
		observed[o.ResourceID] = !undeclared[o.ResourceID]
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.id,c.resource_id,c.claim_kind,c.last_observed_at FROM external_claims c JOIN resource_instances r ON r.id=c.resource_id WHERE r.provider_id=$1 AND c.cleared_at IS NULL`, providerID)
	if err != nil {
		return series, err
	}
	type active struct{ id, resource, kind, last string }
	var activeClaims []active
	for rows.Next() {
		var c active
		if err := rows.Scan(&c.id, &c.resource, &c.kind, &c.last); err != nil {
			rows.Close()
			return series, err
		}
		activeClaims = append(activeClaims, c)
	}
	rows.Close()
	now := time.Now().UTC()
	for _, claim := range activeClaims {
		if claim.kind == ClaimOwnerUse && !ownerUseClearable(claim.id, claim.last, now) {
			continue
		}
		if observed[claim.resource] && !seen[claim.id] {
			if _, err := tx.ExecContext(ctx, `UPDATE external_claims SET cleared_at=$1 WHERE id=$2 AND cleared_at IS NULL`, t, claim.id); err != nil {
				return series, err
			}
		}
	}
	return series, nil
}

type settledDisk struct {
	id, node, filesystem string
	hot                  bool
}

func settleReportedDisksTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, providerID string, reported []string, t string) error {
	var returning, retiring bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM resource_instances WHERE provider_id=$1 AND kind='disk' AND admin_state='retired' AND id=ANY($2::text[])),
		EXISTS(SELECT 1 FROM resource_instances r WHERE r.provider_id=$1 AND r.kind='disk' AND r.admin_state='enabled' AND NOT (r.id=ANY($2::text[]))
			AND NOT EXISTS(SELECT 1 FROM lease_items li JOIN leases l ON l.id=li.lease_id WHERE li.resource_id=r.id AND l.state IN `+liveLeaseStates+`))`,
		providerID, reported).Scan(&returning, &retiring); err != nil {
		return err
	}
	if !returning && !retiring {
		return nil
	}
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
	 COALESCE((SELECT evidence_json FROM resource_observations o WHERE o.resource_id=r.id ORDER BY id DESC LIMIT 1),'{}'),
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
		var evidence string
		var leased, claimed bool
		if err := rows.Scan(&r.ID, &r.NodeID, &r.ProviderID, &r.Kind, &r.StableIdentity, &binding, &attrs, &r.AdminState, &r.QuarantineReason, &observed, &valid, &evidence, &leased, &claimed, &r.DeclaredNodeID, &r.NodeDisabled); err != nil {
			return nil, err
		}
		r.ProcessesUnknown = ProcessesUnknown(json.RawMessage(evidence))
		r.Binding = json.RawMessage(binding)
		r.Attributes = json.RawMessage(attrs)
		r.DerivedState = "unknown"
		if r.AdminState != "enabled" {
			r.DerivedState = r.AdminState
		} else if r.Kind == "gpu" && (r.DeclaredNodeID == nil || *r.DeclaredNodeID != r.NodeID) && !leased {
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

const attemptNeverStarted = `a.pid IS NULL AND NOT EXISTS(SELECT 1 FROM attempt_processes ap WHERE ap.attempt_id=a.id)`

const attemptCannotRunReason = `CASE
	WHEN ` + attemptNeverStarted + ` THEN 'never started'
	WHEN n.booted_at::timestamptz > a.started_at::timestamptz + interval '2 minutes' THEN 'node rebooted since it started'
	WHEN a.process_absent_at IS NOT NULL THEN 'its executor found its process and container gone'
	END`

const safeStaleLeases = `SELECT l.id,l.attempt_id,l.coordination_epoch FROM leases l LEFT JOIN attempts a ON a.id=l.attempt_id` + attemptNodeJoins + `
	WHERE l.state='stale' AND (l.attempt_id IS NULL OR (` + attemptCannotRunReason + `) IS NOT NULL)
	ORDER BY l.id`

func (s *Store) ReconcileSafeStaleLeases(ctx context.Context) (int, error) {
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

var errNotReconciled = errors.New("stale lease not reconciled")

func attemptCannotRunTx(ctx context.Context, tx *sql.Tx, attemptID string) (sql.NullString, error) {
	var reason sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT `+attemptCannotRunReason+` FROM attempts a`+attemptNodeJoins+` WHERE a.id=$1`, attemptID).Scan(&reason)
	return reason, err
}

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

func vmExplains(evidence json.RawMessage) bool {
	var e struct {
		Explains bool `json:"kairo_vm_explains"`
	}
	return json.Unmarshal(evidence, &e) == nil && e.Explains
}
