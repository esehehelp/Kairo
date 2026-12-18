package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"kairo/internal/id"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

type Reservation struct {
	Lease           Lease              `json:"lease"`
	Execution       ExecutionRequest   `json:"execution"`
	Argv            []string           `json:"argv"`
	CWD             string             `json:"cwd"`
	Resources       []ResourceInstance `json:"resources"`
	GateGenerations map[string]int64   `json:"gate_generations"`
	Gang            *GangLaunch        `json:"gang,omitempty"`
}

type Launch struct {
	Execution            ExecutionRequest             `json:"execution"`
	Attempt              Attempt                      `json:"attempt"`
	Lease                Lease                        `json:"lease"`
	AuthorizationID      string                       `json:"authorization_id"`
	AuthorizationToken   string                       `json:"authorization_token"`
	WorkerToken          string                       `json:"worker_token"`
	Argv                 []string                     `json:"argv"`
	CWD                  string                       `json:"cwd"`
	Resources            []ResourceInstance           `json:"resources"`
	InputContinuationRef *string                      `json:"input_continuation_ref,omitempty"`
	Gang                 *GangLaunch                  `json:"gang,omitempty"`
	Service              *ServiceLaunch               `json:"service,omitempty"`
	Env                  map[string]string            `json:"env,omitempty"`
	ScratchTmpdir        bool                         `json:"scratch_tmpdir,omitempty"`
	Ports                []Port                       `json:"ports,omitempty"`
	RunID                string                       `json:"run_id,omitempty"`
	Inputs               []data.LaunchInput           `json:"inputs,omitempty"`
	Confine              bool                         `json:"confine,omitempty"`
	Store                string                       `json:"store,omitempty"`
	Source               *LaunchSource                `json:"source,omitempty"`
	StreamSource         *LaunchSource                `json:"stream_source,omitempty"`
	Image                string                       `json:"image,omitempty"`
	Streams              []data.LaunchStream          `json:"streams,omitempty"`
	BenchDisk            string                       `json:"bench_disk,omitempty"`
	RAMUnknown           bool                         `json:"ram_unknown,omitempty"`
	Secrets              map[string]map[string][]byte `json:"secrets,omitempty"`
}

func leaseQuantityTx(ctx context.Context, tx *sql.Tx, leaseID, kind string) (int64, error) {
	var quantity int64
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(quantity),0) FROM lease_items WHERE lease_id=$1 AND kind=$2`, leaseID, kind).Scan(&quantity)
	return quantity, err
}

type gpuConstraints struct {
	SameNode bool   `json:"same_node"`
	MinTotal int64  `json:"min_total_memory_bytes"`
	MinFree  int64  `json:"min_observed_free_memory_bytes"`
	Device   string `json:"device,omitempty"`
	MinCC    string `json:"min_compute_capability,omitempty"`
}

type conflictPolicy struct {
	External     string `json:"on_external_claim"`
	Unattributed string `json:"on_unattributed_activity"`
	Stale        string `json:"on_stale_observation"`
}

type requestRow struct {
	ID, Type, Kind, Filesystem string
	Quantity                   int64
	Constraints, Policy        string
}

type executionCandidate struct {
	execution    ExecutionRequest
	argvJSON     string
	selectorJSON string
}

type pollFailure struct {
	since time.Time
	last  string
	count int
}

const pollAlertAfter = time.Minute

type pollFailures struct {
	mu     sync.Mutex
	failed map[string]pollFailure
}

func (p *pollFailures) record(executorID string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		if f, ok := p.failed[executorID]; ok {
			slog.Default().Info("an executor's polls succeed again", "executor_id", executorID, "failed_since", formatInstant(f.since, time.UTC), "failures", f.count)
			delete(p.failed, executorID)
		}
		return
	}
	if p.failed == nil {
		p.failed = map[string]pollFailure{}
	}
	f, ok := p.failed[executorID]
	if !ok {
		f.since = time.Now().UTC()
		slog.Default().Warn("an executor's poll failed: work placed on it waits until one succeeds", "executor_id", executorID, "error", err.Error())
	}
	f.last = err.Error()
	f.count++
	p.failed[executorID] = f
}

type failingPolls struct {
	executorID string
	pollFailure
}

func (p *pollFailures) failingFor(at time.Time, after time.Duration) []failingPolls {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []failingPolls
	for id, f := range p.failed {
		if at.Sub(f.since) >= after {
			out = append(out, failingPolls{id, f})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].executorID < out[j].executorID })
	return out
}

func (p *pollFailures) note(executorID string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, ok := p.failed[executorID]
	if !ok {
		return ""
	}
	return "; its polls have failed since " + formatInstant(f.since, time.UTC) + ", last: " + f.last
}

func (s *Store) ReserveNext(ctx context.Context, executorID string) (*Reservation, error) {
	reservation, err := s.reserveNext(ctx, executorID)
	if err == nil || ctx.Err() == nil {
		s.polls.record(executorID, err)
	}
	return reservation, err
}

func (s *Store) reserveNext(ctx context.Context, executorID string) (*Reservation, error) {
	if reservation, err := s.deliverGangLease(ctx, executorID); reservation != nil || err != nil {
		return reservation, err
	}
	gate := s.lastPass.Load()
	if since := time.Since(time.Unix(0, gate)); since < idlePassInterval {
		if work, err := s.planWork(ctx, executorID, s.passThrottle <= 0, s.passEvent.Load()); err != nil || !work {
			return nil, err
		}
	}
	turn := false
	release := func() {
		if turn {
			turn = false
			<-s.passTurn
		}
	}
	defer release()
	if s.passTurn != nil {
		select {
		case s.passTurn <- struct{}{}:
			turn = true
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if passed := s.lastPass.Load(); passed != gate && time.Since(time.Unix(0, passed)) < idlePassInterval {
			if work, err := s.planWork(ctx, executorID, s.passThrottle <= 0, s.passEvent.Load()); err != nil || !work {
				return nil, err
			}
		}
	}
	event, err := s.lastEvent(ctx)
	if err != nil {
		return nil, err
	}
	history := s.runHistory(ctx)
	perf := s.nodePerf(ctx)
	started := time.Now()
	var reservation *Reservation
	var gangPlaced, complete bool
	err = dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		reservation, gangPlaced, complete, err = s.reserveTx(ctx, tx, executorID, history, perf)
		return err
	})
	if err != nil {
		return nil, err
	}
	if complete {
		s.lastPass.Store(started.UnixNano())
		s.passEvent.Store(event)
	}
	release()
	if gangPlaced {
		return s.deliverGangLease(ctx, executorID)
	}
	return reservation, nil
}

func (s *Store) reserveTx(ctx context.Context, tx *sql.Tx, executorID string, history *runHistory, perf *nodePerf) (reservation *Reservation, gangPlaced, complete bool, err error) {
	if ok, err := callerMayPlanTx(ctx, tx, executorID); err != nil || !ok {
		return nil, false, false, err
	}
	ctx = withRoomsMemo(data.WithPassMemo(ctx))
	m, err := loadPlanModel(ctx, tx, s.policy, executorID)
	if err != nil {
		return nil, false, false, err
	}
	m.perf = perf
	m.secretKeyID = s.secretKeyIDOrEmpty()
	if _, err := resplitWaitingSecretsTx(ctx, tx); err != nil {
		return nil, false, false, err
	}
	candidates, err := loadPlanCandidates(ctx, tx, m)
	if err != nil {
		return nil, false, false, err
	}
	if err = loadEstimates(ctx, tx, m, candidates, history); err != nil {
		return nil, false, false, err
	}
	candidates = settlePending(m, candidates)
	p := newPlanner(m, false)
	caller, _ := m.executor(executorID)
	waits := map[string]planWait{}
	var reserved []string
	err = p.order(candidates, func(c *planCandidate) (bool, error) {
		placement := p.place(c)
		if c.pending {
			return false, nil
		}
		switch {
		case placement.terminal != "":
			if err := dbtx.Writable(ctx, tx); err != nil {
				return true, err
			}
			return false, terminalizeAdmissionTx(ctx, tx, c.execution, placement.terminal)
		case placement.move != nil:
			if err := dbtx.Writable(ctx, tx); err != nil {
				return true, err
			}
			mv := placement.move
			ordered, err := data.OrderOutputMoveTx(ctx, tx, c.execution.ID, c.execution.ProjectScopeID, mv.home, mv.to, mv.estimate)
			if err != nil {
				return false, err
			}
			if !ordered {
				placement.wait = planWait{reason: "output_elsewhere", node: mv.home.NodeID, message: "its run's output directory is on " + mv.home.NodeID + "; " + mv.to + " has no usable volatile store with room to bring it to (" + formatBytes(mv.home.Bytes) + ")"}
			}
			waits[c.execution.ID] = placement.wait
		case placement.replan != nil:
			if err := dbtx.Writable(ctx, tx); err != nil {
				return true, err
			}
			if _, err := replanInputsNodeTx(ctx, tx, c, placement.replan); err != nil {
				return false, err
			}
			waits[c.execution.ID] = placement.wait
		case len(placement.slots) == 0:
			waits[c.execution.ID] = placement.wait
		case c.gangID != "":
			if err := dbtx.Writable(ctx, tx); err != nil {
				return true, err
			}
			for i, slot := range placement.slots {
				placement.slots[i].executor = m.onNode(slot, caller, c.ranks[i].candidate.selectorJSON)
			}
			placed, placeErr := placeGangTx(ctx, tx, c.gangID, placement.slots, m.policy.GangSegmentPrefix)
			if placeErr != nil || placed {
				gangPlaced = placed
				for _, r := range c.ranks {
					reserved = append(reserved, r.candidate.execution.ID)
				}
				return true, placeErr
			}
		case m.onNode(placement.slots[0], caller, c.selectorJSON).id != executorID:
			slot := placement.slots[0]
			waits[c.execution.ID] = planWait{reason: "awaiting_executor", node: slot.fit.node, message: "placed on executor " + slot.executor.id + ", which reserves it when it next polls" + s.polls.note(slot.executor.id)}
		default:
			if err := dbtx.Writable(ctx, tx); err != nil {
				return true, err
			}
			fit := placement.slots[0].fit
			r, failed, writeErr := reserveUnderSavepointTx(ctx, tx, executorID, c.executionCandidate, fit)
			if writeErr != nil {
				return true, writeErr
			}
			if failed != nil {
				p.ov.give(fit, c.execution.ID)
				slog.Default().Warn("reservation failed", "execution_id", c.execution.ID, "executor_id", executorID, "error", failed)
				waits[c.execution.ID] = planWait{reason: "reservation_failed", node: fit.node, message: "placed on executor " + executorID + ", and writing its reservation failed: " + failed.Error()}
				return false, nil
			}
			reservation = r
			return r != nil, nil
		}
		return false, nil
	})
	if err != nil {
		return nil, false, false, err
	}
	if err = saveMeasureRequestsTx(ctx, tx, p.measure); err != nil {
		return nil, false, false, err
	}
	complete = reservation == nil && !gangPlaced
	if err = saveWaitsTx(ctx, tx, waits, complete); err == nil && complete {
		err = saveNodeAlertsTx(ctx, tx, m)
	}
	if err != nil {
		return nil, false, false, err
	}
	if reservation != nil {
		reserved = append(reserved, reservation.Execution.ID)
	}
	for _, id := range reserved {
		if _, err = tx.ExecContext(ctx, `DELETE FROM admission_waits WHERE execution_id=$1`, id); err != nil {
			return nil, false, false, err
		}
		if err = endWaitHistoryTx(ctx, tx, id, now()); err != nil {
			return nil, false, false, err
		}
	}
	return reservation, gangPlaced, complete, nil
}

const idlePassInterval = 10 * time.Second

var placementQuietEvents = []string{"copy_checked", "copy_ordered", "pack_ordered", "packed",
	"source_kept", "source_snapshot_recorded", "source_snapshot_pruned", "source_snapshot_restored", "device_setting_applied", "device_setting_requested",
	"device_setting_cleared", "device_policy_decision", "database_checked", "stream_epoch", "scope_created", "output_created", "scratch_created", "scratch_kept"}

func (s *Store) SetPassThrottle(d time.Duration) { s.passThrottle = d }

func (s *Store) lastEvent(ctx context.Context) (int64, error) {
	var event int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(sequence),0) FROM coordination_events`).Scan(&event)
	return event, err
}

func (s *Store) planWork(ctx context.Context, executorID string, settled bool, since int64) (bool, error) {
	var work, fresh bool
	err := s.db.QueryRowContext(ctx, `WITH waiting AS (SELECT e.id FROM execution_requests e WHERE e.state='waiting'
		AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.execution_id=e.id AND l.state!='released')
		AND NOT EXISTS (
			SELECT 1 FROM admission_gates g
			WHERE g.scope_id IN(e.project_scope_id,e.queue_scope_id,e.task_scope_id) AND g.state!='open'
		))
		SELECT EXISTS(SELECT 1 FROM waiting) OR EXISTS(SELECT 1 FROM admission_waits),
			EXISTS(SELECT 1 FROM waiting w WHERE NOT EXISTS(SELECT 1 FROM admission_waits a WHERE a.execution_id=w.id))
			OR EXISTS(SELECT 1 FROM admission_waits a JOIN executors x ON x.node_id=a.node_id WHERE x.id=$1 AND a.reason_code='awaiting_executor')
			OR EXISTS(SELECT 1 FROM coordination_events WHERE sequence>$2 AND event_type<>ALL($3::text[]))`, executorID, since, placementQuietEvents).Scan(&work, &fresh)
	return work && (settled || fresh), err
}

func callerMayPlanTx(ctx context.Context, tx *sql.Tx, executorID string) (bool, error) {
	var nodeID string
	var enabled bool
	err := tx.QueryRowContext(ctx, `SELECT node_id,enabled FROM executors WHERE id=$1`, executorID).Scan(&nodeID, &enabled)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !enabled {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	quarantined, err := nodeQuarantinedTx(ctx, tx, nodeID)
	return !quarantined, err
}

func reserveUnderSavepointTx(ctx context.Context, tx *sql.Tx, executorID string, candidate executionCandidate, fit planFit) (*Reservation, error, error) {
	if _, err := tx.ExecContext(ctx, `SAVEPOINT reserve_candidate`); err != nil {
		return nil, nil, err
	}
	r, failed := writeReservationTx(ctx, tx, executorID, candidate, fit)
	if failed != nil {
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT reserve_candidate`); err != nil {
			return nil, nil, err
		}
	}
	if _, err := tx.ExecContext(ctx, `RELEASE SAVEPOINT reserve_candidate`); err != nil {
		return nil, nil, err
	}
	if failed != nil && ctx.Err() != nil {
		return nil, nil, failed
	}
	return r, failed, nil
}

func writeReservationTx(ctx context.Context, tx *sql.Tx, executorID string, candidate executionCandidate, fit planFit) (*Reservation, error) {
	gates, err := executionGatesTx(ctx, tx, candidate.execution.ID)
	if err != nil {
		return nil, err
	}
	for _, gate := range gates {
		if gate.State != "open" {
			return nil, nil
		}
	}
	epoch := int64(1)
	var previous sql.NullInt64
	if err = tx.QueryRowContext(ctx, `SELECT MAX(coordination_epoch) FROM leases WHERE execution_id=$1`, candidate.execution.ID).Scan(&previous); err != nil {
		return nil, err
	}
	if previous.Valid {
		epoch = previous.Int64 + 1
	}
	leaseID, stamp := id.New("lea"), now()
	expires := time.Now().UTC().Add(30 * time.Second).Format(time.RFC3339Nano)
	if _, err = tx.ExecContext(ctx, `INSERT INTO leases(id,execution_id,executor_id,coordination_epoch,state,expires_at,created_at,store_id,ram_unknown) VALUES($1,$2,$3,$4,'reserved',$5,$6,NULLIF($7,''),$8)`, leaseID, candidate.execution.ID, executorID, epoch, expires, stamp, fit.store, fit.ramUnknown); err != nil {
		return nil, err
	}
	gateGenerations := make(map[string]int64, len(gates))
	for _, gate := range gates {
		gateGenerations[gate.ScopeID] = gate.Generation
		if _, err = tx.ExecContext(ctx, `INSERT INTO lease_gate_snapshots(lease_id,scope_id,generation) VALUES($1,$2,$3)`, leaseID, gate.ScopeID, gate.Generation); err != nil {
			return nil, err
		}
	}
	resources := make([]ResourceInstance, 0, len(fit.gpus))
	for _, resourceID := range fit.gpus {
		var r ResourceInstance
		var binding, attributes string
		if err = tx.QueryRowContext(ctx, `SELECT id,node_id,provider_id,kind,stable_identity,binding_json,attributes_json,admin_state,quarantine_reason FROM resource_instances WHERE id=$1`, resourceID).Scan(&r.ID, &r.NodeID, &r.ProviderID, &r.Kind, &r.StableIdentity, &binding, &attributes, &r.AdminState, &r.QuarantineReason); err != nil {
			return nil, err
		}
		r.Binding, r.Attributes = json.RawMessage(binding), json.RawMessage(attributes)
		resources = append(resources, r)
		if _, err = tx.ExecContext(ctx, `INSERT INTO lease_items(lease_id,resource_id,kind,quantity,filesystem) VALUES($1,$2,'gpu',1,'')`, leaseID, resourceID); err != nil {
			return nil, err
		}
	}
	for _, c := range mergedCapacity(fit.capacity) {
		if c.key.kind == "cpu" || c.key.kind == "ram" {
			continue
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lease_items(lease_id,resource_id,kind,quantity,filesystem) VALUES($1,$2,$3,$4,$5)`, leaseID, c.resourceID, c.key.kind, c.quantity, c.key.filesystem); err != nil {
			return nil, err
		}
	}
	if err = appendCoordinationEventTx(ctx, tx, "lease_reserved", &candidate.execution.ProjectScopeID, "lease", leaseID, &epoch, map[string]any{"execution_id": candidate.execution.ID, "gate_generations": gateGenerations}); err != nil {
		return nil, err
	}
	if err = json.Unmarshal([]byte(candidate.argvJSON), &candidate.execution.Argv); err != nil {
		return nil, err
	}
	candidate.execution.ExecutorSelector = json.RawMessage(candidate.selectorJSON)
	sortResources(resources)
	lease := Lease{ID: leaseID, ExecutionID: candidate.execution.ID, ExecutorID: executorID, CoordinationEpoch: epoch, State: "reserved", CreatedAt: stamp, ExpiresAt: &expires}
	return &Reservation{Lease: lease, Execution: candidate.execution, Argv: candidate.execution.Argv, CWD: candidate.execution.CWD, Resources: resources, GateGenerations: gateGenerations}, nil
}

const ContainerRuntimeAttribute = selectors.ContainerRuntimeAttribute

func loadResourceRequestsTx(ctx context.Context, tx *sql.Tx, executionID string) ([]requestRow, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,request_type,kind,quantity,filesystem,constraints_json,policy_json FROM resource_requests WHERE execution_id=$1 ORDER BY request_type DESC,id`, executionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var requests []requestRow
	for rows.Next() {
		var request requestRow
		if err = rows.Scan(&request.ID, &request.Type, &request.Kind, &request.Quantity, &request.Filesystem, &request.Constraints, &request.Policy); err != nil {
			return nil, err
		}
		requests = append(requests, request)
	}
	return requests, rows.Err()
}

func terminalizeAdmissionTx(ctx context.Context, tx *sql.Tx, execution ExecutionRequest, reason string) error {
	stamp := now()
	detail, _ := json.Marshal(map[string]string{"reason": reason})
	if _, err := tx.ExecContext(ctx, `INSERT INTO admission_blocks(id,execution_id,reason_code,detail_json,created_at) VALUES($1,$2,$3,$4,$5)`, id.New("blk"), execution.ID, reason, string(detail), stamp); err != nil {
		return err
	}
	cause := "admission_" + reason
	result, err := tx.ExecContext(ctx, `UPDATE execution_requests SET state='terminal',terminal_cause=$1,terminal_at=$2 WHERE id=$3 AND state='waiting'`, cause, stamp, execution.ID)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return ErrExecutionStarted
	}
	return appendCoordinationEventTx(ctx, tx, "execution_terminal", &execution.ProjectScopeID, "execution", execution.ID, nil, map[string]string{"cause": cause})
}

func executionGatesTx(ctx context.Context, tx *sql.Tx, executionID string) ([]AdmissionGate, error) {
	rows, err := tx.QueryContext(ctx, `SELECT g.scope_id,g.state,g.generation,g.updated_at FROM execution_requests e JOIN admission_gates g ON g.scope_id IN(e.project_scope_id,e.queue_scope_id,e.task_scope_id) WHERE e.id=$1 ORDER BY g.scope_id`, executionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var gates []AdmissionGate
	for rows.Next() {
		var gate AdmissionGate
		if err = rows.Scan(&gate.ScopeID, &gate.State, &gate.Generation, &gate.UpdatedAt); err != nil {
			return nil, err
		}
		gates = append(gates, gate)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(gates) == 0 {
		return nil, ErrNotFound
	}
	return gates, nil
}

func validateLeaseGatesTx(ctx context.Context, tx *sql.Tx, leaseID string) error {
	var mismatches int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_gate_snapshots s LEFT JOIN admission_gates g ON g.scope_id=s.scope_id WHERE s.lease_id=$1 AND (g.scope_id IS NULL OR g.state!='open' OR g.generation!=s.generation)`, leaseID).Scan(&mismatches)
	if err != nil {
		return err
	}
	var captured, expected int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_gate_snapshots WHERE lease_id=$1`, leaseID).Scan(&captured); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, `SELECT 1+(e.queue_scope_id IS NOT NULL)::int+(e.task_scope_id IS NOT NULL)::int FROM leases l JOIN execution_requests e ON e.id=l.execution_id WHERE l.id=$1`, leaseID).Scan(&expected); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if mismatches != 0 || captured != expected {
		return fmt.Errorf("%w: admission gate changed after reservation", ErrGateClosed)
	}
	return nil
}

func (s *Store) ValidateReservation(ctx context.Context, leaseID string, epoch int64) error {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executionID, state string
	if err = tx.QueryRowContext(ctx, `SELECT execution_id,state FROM leases WHERE id=$1 AND coordination_epoch=$2`, leaseID, epoch).Scan(&executionID, &state); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if state != "reserved" {
		return fmt.Errorf("%w: lease is not reserved", ErrStaleEpoch)
	}
	if err = validateLeaseGatesTx(ctx, tx, leaseID); err != nil {
		return err
	}
	type gpuRequest struct {
		constraints gpuConstraints
		policy      conflictPolicy
	}
	var slots []gpuRequest
	requestRows, err := tx.QueryContext(ctx, `SELECT quantity,constraints_json,policy_json FROM resource_requests WHERE execution_id=$1 AND request_type='exclusive' AND kind='gpu' ORDER BY id`, executionID)
	if err != nil {
		return err
	}
	for requestRows.Next() {
		var quantity int64
		var constraintsJSON, policyJSON string
		if err = requestRows.Scan(&quantity, &constraintsJSON, &policyJSON); err != nil {
			requestRows.Close()
			return err
		}
		var r gpuRequest
		_ = json.Unmarshal([]byte(constraintsJSON), &r.constraints)
		_ = json.Unmarshal([]byte(policyJSON), &r.policy)
		for i := int64(0); i < quantity; i++ {
			slots = append(slots, r)
		}
	}
	if err = requestRows.Close(); err != nil {
		return err
	}
	if len(slots) == 0 {
		return nil
	}
	type leasedGPU struct {
		resourceID, identity, cc string
		total, free              sql.NullInt64
		unattributed             bool
	}
	var gpus []leasedGPU
	rows, err := tx.QueryContext(ctx, `SELECT li.resource_id,r.stable_identity,COALESCE(NULLIF(r.attributes_json,'')::jsonb->>'compute_capability',''),o.valid_until,o.total_bytes,o.free_bytes,
		EXISTS(SELECT 1 FROM external_claims c WHERE c.resource_id IN `+sameDevice("li.resource_id")+` AND c.cleared_at IS NULL AND c.claim_kind='external_process'),
		EXISTS(SELECT 1 FROM external_claims c WHERE c.resource_id IN `+sameDevice("li.resource_id")+` AND c.cleared_at IS NULL AND c.claim_kind='unattributed_activity')
		FROM lease_items li JOIN resource_instances r ON r.id=li.resource_id
		LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=li.resource_id ORDER BY id DESC LIMIT 1)
		WHERE li.lease_id=$1 AND li.resource_id IS NOT NULL AND li.kind='gpu' ORDER BY li.resource_id`, leaseID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var g leasedGPU
		var valid sql.NullString
		var external bool
		if err = rows.Scan(&g.resourceID, &g.identity, &g.cc, &valid, &g.total, &g.free, &external, &g.unattributed); err != nil {
			rows.Close()
			return err
		}
		deadline, parseErr := time.Parse(time.RFC3339Nano, valid.String)
		if !valid.Valid || parseErr != nil || !deadline.After(time.Now().UTC()) {
			rows.Close()
			return fmt.Errorf("resource %s has stale observation during prepare", g.resourceID)
		}
		if external {
			rows.Close()
			return fmt.Errorf("resource %s acquired an external claim", g.resourceID)
		}
		gpus = append(gpus, g)
	}
	if err = rows.Close(); err != nil {
		return err
	}
	meets := func(g leasedGPU, r gpuRequest) bool {
		return g.total.Valid && g.total.Int64 >= r.constraints.MinTotal && g.free.Valid && g.free.Int64 >= r.constraints.MinFree &&
			(r.constraints.Device == "" || r.constraints.Device == g.identity) && !s.policy.gpuTooOld(g.cc, r.constraints.MinCC) &&
			(!g.unattributed || r.policy.Unattributed == "allow")
	}
	for _, g := range gpus {
		usable := false
		for _, r := range slots {
			usable = usable || meets(g, r)
		}
		switch {
		case usable:
		case g.unattributed:
			return fmt.Errorf("resource %s has unattributed activity", g.resourceID)
		default:
			return fmt.Errorf("resource %s no longer meets memory constraints", g.resourceID)
		}
	}
	owner := make([]int, len(slots))
	for i := range owner {
		owner[i] = -1
	}
	var assign func(g int, seen []bool) bool
	assign = func(g int, seen []bool) bool {
		for s := range slots {
			if seen[s] || !meets(gpus[g], slots[s]) {
				continue
			}
			seen[s] = true
			if owner[s] < 0 || assign(owner[s], seen) {
				owner[s] = g
				return true
			}
		}
		return false
	}
	for g := range gpus {
		if !assign(g, make([]bool, len(slots))) {
			return fmt.Errorf("the leased GPUs no longer meet the execution's GPU requests together (resource %s has no request left it meets)", gpus[g].resourceID)
		}
	}
	return nil
}

func (s *Store) MarkLeasePrepared(ctx context.Context, leaseID string, epoch int64) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateLeaseGatesTx(ctx, tx, leaseID); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE leases SET state='prepared',prepared_at=$1 WHERE id=$2 AND coordination_epoch=$3 AND state='reserved'`, now(), leaseID, epoch)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return fmt.Errorf("%w: lease is not reserved at this epoch", ErrStaleEpoch)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lease_items SET prepared=TRUE WHERE lease_id=$1`, leaseID); err != nil {
		return err
	}
	var projectID string
	if err = tx.QueryRowContext(ctx, `SELECT e.project_scope_id FROM leases l JOIN execution_requests e ON e.id=l.execution_id WHERE l.id=$1`, leaseID).Scan(&projectID); err != nil {
		return err
	}
	if err = appendCoordinationEventTx(ctx, tx, "lease_prepared", &projectID, "lease", leaseID, &epoch, nil); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ReleaseReservation(ctx context.Context, leaseID string, epoch int64, reason string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executionID, projectID, state string
	var attemptID sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT l.execution_id,e.project_scope_id,l.state,l.attempt_id FROM leases l JOIN execution_requests e ON e.id=l.execution_id WHERE l.id=$1 AND l.coordination_epoch=$2`, leaseID, epoch).Scan(&executionID, &projectID, &state, &attemptID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if state != "reserved" && state != "prepared" && state != "revocation_requested" {
		return fmt.Errorf("%w: lease cannot be released from %s", ErrStaleEpoch, state)
	}
	stamp := now()
	var unsafeExclusive int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_items li
		LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=li.resource_id ORDER BY id DESC LIMIT 1)
		WHERE li.lease_id=$1 AND li.kind='gpu' AND li.resource_id IS NOT NULL AND
		(o.id IS NULL OR (o.valid_until)::timestamptz<=($2)::timestamptz OR (o.observed_at)::timestamptz<=((SELECT created_at FROM leases WHERE id=$3))::timestamptz
		 OR EXISTS(SELECT 1 FROM external_claims c WHERE c.resource_id IN `+sameDevice("li.resource_id")+` AND c.cleared_at IS NULL
		   AND (c.claim_kind='external_process' OR c.claim_kind='unattributed_activity' AND COALESCE(
		     (SELECT rr.policy_json::jsonb->>'on_unattributed_activity' FROM resource_requests rr
		      JOIN leases policy_lease ON policy_lease.execution_id=rr.execution_id
		      WHERE policy_lease.id=li.lease_id AND rr.request_type='exclusive' AND rr.kind=li.kind LIMIT 1),
		     'wait')!='allow')))`, leaseID, stamp, leaseID).Scan(&unsafeExclusive); err != nil {
		return err
	}
	if unsafeExclusive != 0 {
		return errors.New("reservation cleanup lacks a fresh GPU observation allowed by its conflict policy")
	}
	revokedByPause := state == "revocation_requested"
	if attemptID.Valid {
		if _, err = tx.ExecContext(ctx, `UPDATE launch_authorizations SET state='revoked',revoked_at=$1 WHERE attempt_id=$2 AND state='issued'`, stamp, attemptID.String); err != nil {
			return err
		}
		notStarted := sql.NullString{String: NotStartedSignal, Valid: !revokedByPause}
		if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='quiesced',exited_at=COALESCE(exited_at,$1),quiesced_at=$2,exit_signal=COALESCE(exit_signal,$4) WHERE id=$3 AND state='authorized'`, stamp, stamp, attemptID.String, notStarted); err != nil {
			return err
		}
		cause := "launch_aborted"
		if revokedByPause {
			cause = "coordination_revoked"
		} else if reason != "" {
			cause = "launch_aborted: " + reason
		}
		if _, err = tx.ExecContext(ctx, `UPDATE execution_requests SET state='terminal',terminal_cause=$1,terminal_at=$2 WHERE id=$3 AND state='authorized'`, cause, stamp, executionID); err != nil {
			return err
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE leases SET state='released',released_at=$1 WHERE id=$2 AND coordination_epoch=$3 AND state IN('reserved','prepared','revocation_requested')`, stamp, leaseID, epoch)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return fmt.Errorf("%w: lease cannot be released at this epoch", ErrStaleEpoch)
	}
	if revokedByPause {
		if _, err = tx.ExecContext(ctx, `UPDATE pause_targets SET state='quiesced',blocker_reason=NULL,updated_at=$1 WHERE execution_id=$2 AND lease_id=$3 AND state='revoking'`, stamp, executionID, leaseID); err != nil {
			return err
		}
	}
	if err = appendCoordinationEventTx(ctx, tx, "lease_released_before_activation", &projectID, "lease", leaseID, &epoch, map[string]any{"execution_id": executionID, "reason": reason}); err != nil {
		return err
	}
	if err = clearReleasedLeaseSettingsTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) AuthorizeLaunch(ctx context.Context, reservation *Reservation) (*Launch, error) {
	if reservation == nil {
		return nil, errors.New("reservation is required")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var executionID, projectID, leaseState, executionState, executorID string
	var leaseEpoch int64
	var envJSON, inputsJSON, storeID sql.NullString
	var scratchTmpdir, confine bool
	err = tx.QueryRowContext(ctx, `SELECT l.execution_id,e.project_scope_id,l.state,e.state,l.executor_id,l.coordination_epoch,e.env_json,e.scratch_tmpdir,e.inputs_json,e.confine,COALESCE(e.store_id,l.store_id) FROM leases l JOIN execution_requests e ON e.id=l.execution_id WHERE l.id=$1`, reservation.Lease.ID).Scan(&executionID, &projectID, &leaseState, &executionState, &executorID, &leaseEpoch, &envJSON, &scratchTmpdir, &inputsJSON, &confine, &storeID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if executionID != reservation.Execution.ID || leaseEpoch != reservation.Lease.CoordinationEpoch {
		return nil, fmt.Errorf("%w: reservation does not match lease", ErrStaleEpoch)
	}
	env, err := decodeEnv(envJSON)
	if err != nil {
		return nil, err
	}
	if leaseState == "prepared" && executionState == "authorized" {
		launch, err := reissueLaunchTx(ctx, tx, reservation, projectID, executionID, executorID, leaseEpoch)
		if err != nil {
			return nil, err
		}
		if launch.RunID, err = data.RunIDTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if launch.Inputs, err = data.ResolveInputsTx(ctx, tx, executionID, projectID, executorID, inputsJSON); err != nil {
			return nil, err
		}
		launch.Env, launch.ScratchTmpdir, launch.Confine = env, scratchTmpdir, confine || s.ConfinesAll(time.Now())
		if launch.Store, err = data.LaunchStoreTx(ctx, tx, storeID, launch.RunID, executorID); err != nil {
			return nil, err
		}
		if launch.Source, err = launchSourceTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if launch.StreamSource, err = launchStreamSourceTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if launch.Image, err = launchImageTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if launch.Ports, err = launchPortsTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if launch.Streams, err = data.LaunchStreamsTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if launch.BenchDisk, err = launchBenchDiskTx(ctx, tx, executionID); err != nil {
			return nil, err
		}
		if err = tx.QueryRowContext(ctx, `SELECT ram_unknown FROM leases WHERE id=$1`, launch.Lease.ID).Scan(&launch.RAMUnknown); err != nil {
			return nil, err
		}
		if launch.Secrets, err = s.launchSecretsTx(ctx, tx, executionID, projectID); err != nil {
			return nil, err
		}
		if launch.Service != nil {
			if launch.Service.API, err = s.daemonAPITx(ctx, tx, launch.Service.VNI); err != nil {
				return nil, err
			}
			if launch.Service.Gateway, err = s.egressGatewayTx(ctx, tx, launch.Service.VNI, executorID, launch.Attempt.ID); err != nil {
				return nil, err
			}
		}
		return launch, tx.Commit()
	}
	if leaseState != "prepared" || executionState != "waiting" {
		return nil, fmt.Errorf("%w: lease=%s execution=%s", ErrExecutionStarted, leaseState, executionState)
	}
	if err = validateLeaseGatesTx(ctx, tx, reservation.Lease.ID); err != nil {
		return nil, err
	}
	if moving, err := data.StoreBeingMovedTx(ctx, tx, storeID.String); err != nil {
		return nil, err
	} else if moving != "" {
		return nil, fmt.Errorf("%w: %s", ErrGateClosed, moving)
	}
	if unended, err := data.InputsUnendedTx(ctx, tx, projectID, inputsJSON); err != nil {
		return nil, err
	} else if unended != "" {
		return nil, fmt.Errorf("%w: %s", ErrGateClosed, unended)
	}
	gang, err := gangLaunchGateTx(ctx, tx, reservation.Lease.ID)
	if err != nil {
		return nil, err
	}
	attemptID, stamp := id.New("att"), now()
	if _, err = tx.ExecContext(ctx, `INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch,authorized_at) VALUES($1,$2,'authorized',$3,$4,$5)`, attemptID, executionID, executorID, leaseEpoch, stamp); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE leases SET attempt_id=$1 WHERE id=$2 AND attempt_id IS NULL`, attemptID, reservation.Lease.ID); err != nil {
		return nil, err
	}
	token, tokenHash, err := newSecret("")
	if err != nil {
		return nil, err
	}
	authorizationID := id.New("auth")
	if _, err = tx.ExecContext(ctx, `INSERT INTO launch_authorizations(id,lease_id,attempt_id,coordination_epoch,token_hash,state,issued_at) VALUES($1,$2,$3,$4,$5,'issued',$6)`, authorizationID, reservation.Lease.ID, attemptID, leaseEpoch, tokenHash, stamp); err != nil {
		return nil, err
	}
	workerToken, workerTokenHash, err := newSecret("kairo_worker_")
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO attempt_tokens(attempt_id,lease_id,coordination_epoch,token_hash,issued_at) VALUES($1,$2,$3,$4,$5)`, attemptID, reservation.Lease.ID, leaseEpoch, workerTokenHash, stamp); err != nil {
		return nil, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE execution_requests SET state='authorized',authorized_at=$1 WHERE id=$2 AND state='waiting'`, stamp, executionID)
	if err != nil {
		return nil, err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return nil, ErrExecutionStarted
	}
	if err = appendCoordinationEventTx(ctx, tx, "launch_authorized", &projectID, "attempt", attemptID, &leaseEpoch, map[string]string{"execution_id": executionID, "lease_id": reservation.Lease.ID, "authorization_id": authorizationID}); err != nil {
		return nil, err
	}
	runID, err := data.RunIDTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	launchStore, err := data.LaunchStoreTx(ctx, tx, storeID, runID, executorID)
	if err != nil {
		return nil, err
	}
	inputs, err := data.ResolveInputsTx(ctx, tx, executionID, projectID, executorID, inputsJSON)
	if err != nil {
		return nil, err
	}
	if len(inputs) > 0 {
		read, err := json.Marshal(inputs)
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE attempts SET inputs_json=$1 WHERE id=$2 AND inputs_json IS NULL`, string(read), attemptID); err != nil {
			return nil, err
		}
	}
	source, err := launchSourceTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	streamSource, err := launchStreamSourceTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	image, err := launchImageTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	ports, err := launchPortsTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	streams, err := data.LaunchStreamsTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	benchDisk, err := launchBenchDiskTx(ctx, tx, executionID)
	if err != nil {
		return nil, err
	}
	var ramUnknown bool
	if err = tx.QueryRowContext(ctx, `SELECT ram_unknown FROM leases WHERE id=$1`, reservation.Lease.ID).Scan(&ramUnknown); err != nil {
		return nil, err
	}
	var service *ServiceLaunch
	if image != "" {
		if service, err = serviceLaunchTx(ctx, tx, attemptID, executorID); err != nil {
			return nil, err
		}
		if service != nil {
			if service.API, err = s.daemonAPITx(ctx, tx, service.VNI); err != nil {
				return nil, err
			}
			if service.Gateway, err = s.egressGatewayTx(ctx, tx, service.VNI, executorID, attemptID); err != nil {
				return nil, err
			}
			if s.daemonAPI.node != "" {
				var node string
				if err := tx.QueryRowContext(ctx, `SELECT node_id FROM executors WHERE id=$1`, executorID).Scan(&node); err != nil {
					return nil, err
				}
				if node == s.daemonAPI.node {
					service.Nameserver = ""
				}
			}
		}
	}
	secrets, err := s.launchSecretsTx(ctx, tx, executionID, projectID)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}

	reservation.Lease.AttemptID = &attemptID
	attempt := Attempt{ID: attemptID, ExecutionID: executionID, State: "authorized", ExecutorID: executorID, CoordinationEpoch: leaseEpoch}
	launch := &Launch{
		Execution:            reservation.Execution,
		Attempt:              attempt,
		Lease:                reservation.Lease,
		AuthorizationID:      authorizationID,
		AuthorizationToken:   token,
		WorkerToken:          workerToken,
		Argv:                 append([]string(nil), reservation.Argv...),
		CWD:                  reservation.CWD,
		Resources:            append([]ResourceInstance(nil), reservation.Resources...),
		InputContinuationRef: reservation.Execution.InputContinuationRef,
		Gang:                 gang,
		Service:              service,
		Env:                  env,
		ScratchTmpdir:        scratchTmpdir,
		RunID:                runID,
		Inputs:               inputs,
		Confine:              confine || s.ConfinesAll(time.Now()),
		Store:                launchStore,
		Source:               source,
		StreamSource:         streamSource,
		Image:                image,
		Ports:                ports,
		Streams:              streams,
		BenchDisk:            benchDisk,
		RAMUnknown:           ramUnknown,
		Secrets:              secrets,
	}
	launch.Execution.State = "authorized"
	launch.Execution.AuthorizedAt = &stamp
	return launch, nil
}

func reissueLaunchTx(ctx context.Context, tx *sql.Tx, reservation *Reservation, projectID, executionID, executorID string, epoch int64) (*Launch, error) {
	leaseID := reservation.Lease.ID
	var attemptID, attemptState, authorizationID, authorizationState string
	err := tx.QueryRowContext(ctx, `SELECT a.id,a.state,la.id,la.state FROM leases l JOIN attempts a ON a.id=l.attempt_id
		JOIN launch_authorizations la ON la.attempt_id=a.id WHERE l.id=$1`, leaseID).Scan(&attemptID, &attemptState, &authorizationID, &authorizationState)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: lease has no authorized attempt", ErrExecutionStarted)
	}
	if err != nil {
		return nil, err
	}
	if attemptState != "authorized" || authorizationState != "issued" {
		return nil, fmt.Errorf("%w: attempt=%s authorization=%s", ErrExecutionStarted, attemptState, authorizationState)
	}
	if err = validateLeaseGatesTx(ctx, tx, leaseID); err != nil {
		return nil, err
	}
	gang, placementState, err := gangLaunchTx(ctx, tx, leaseID)
	if err != nil {
		return nil, err
	}
	if gang != nil && placementState == "aborted" {
		return nil, ErrGangAborted
	}
	token, tokenHash, err := newSecret("")
	if err != nil {
		return nil, err
	}
	workerToken, workerTokenHash, err := newSecret("kairo_worker_")
	if err != nil {
		return nil, err
	}
	stamp := now()
	if _, err = tx.ExecContext(ctx, `UPDATE launch_authorizations SET token_hash=$1,issued_at=$2 WHERE id=$3 AND state='issued'`, tokenHash, stamp, authorizationID); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE attempt_tokens SET token_hash=$1,issued_at=$2 WHERE attempt_id=$3`, workerTokenHash, stamp, attemptID); err != nil {
		return nil, err
	}
	var authorizedAt sql.NullString
	if err = tx.QueryRowContext(ctx, `SELECT authorized_at FROM execution_requests WHERE id=$1`, executionID).Scan(&authorizedAt); err != nil {
		return nil, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "launch_reauthorized", &projectID, "attempt", attemptID, &epoch, map[string]string{"execution_id": executionID, "lease_id": leaseID, "authorization_id": authorizationID}); err != nil {
		return nil, err
	}
	var service *ServiceLaunch
	if address, err := attemptServiceAddressTx(ctx, tx, attemptID); err != nil {
		return nil, err
	} else if address != "" {
		if service, err = serviceLaunchTx(ctx, tx, attemptID, executorID); err != nil {
			return nil, err
		}
	}
	reservation.Lease.AttemptID = &attemptID
	launch := &Launch{
		Execution:            reservation.Execution,
		Attempt:              Attempt{ID: attemptID, ExecutionID: executionID, State: "authorized", ExecutorID: executorID, CoordinationEpoch: epoch},
		Lease:                reservation.Lease,
		AuthorizationID:      authorizationID,
		AuthorizationToken:   token,
		WorkerToken:          workerToken,
		Argv:                 append([]string(nil), reservation.Argv...),
		CWD:                  reservation.CWD,
		Resources:            append([]ResourceInstance(nil), reservation.Resources...),
		InputContinuationRef: reservation.Execution.InputContinuationRef,
		Gang:                 gang,
		Service:              service,
	}
	launch.Execution.State = "authorized"
	if authorizedAt.Valid {
		launch.Execution.AuthorizedAt = &authorizedAt.String
	}
	return launch, nil
}

func (s *Store) ActivateLaunch(ctx context.Context, attemptID, leaseID string, epoch int64, token string, pid int, processIdentity string) error {
	if pid <= 0 || processIdentity == "" {
		return errors.New("launcher pid and process identity are required")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return err
	}
	var activated bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM launch_authorizations la JOIN attempts a ON a.id=la.attempt_id
		WHERE la.attempt_id=$1 AND la.lease_id=$2 AND la.coordination_epoch=$3 AND la.token_hash=$4 AND la.state='consumed'
		AND a.pid=$5 AND a.process_identity=$6)`, attemptID, leaseID, epoch, hashToken(token), pid, processIdentity).Scan(&activated); err != nil {
		return err
	}
	if activated {
		return tx.Commit()
	}
	if err = validateLeaseGatesTx(ctx, tx, leaseID); err != nil {
		return err
	}
	var authorizationID, executionID, projectID string
	err = tx.QueryRowContext(ctx, `SELECT a.id,l.execution_id,e.project_scope_id
		FROM launch_authorizations a JOIN leases l ON l.id=a.lease_id JOIN execution_requests e ON e.id=l.execution_id
		WHERE a.attempt_id=$1 AND a.lease_id=$2 AND a.coordination_epoch=$3 AND a.token_hash=$4 AND a.state='issued'`, attemptID, leaseID, epoch, hashToken(token)).Scan(&authorizationID, &executionID, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		var revoked bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM launch_authorizations
			WHERE attempt_id=$1 AND lease_id=$2 AND coordination_epoch=$3 AND token_hash=$4 AND state='revoked')`, attemptID, leaseID, epoch, hashToken(token)).Scan(&revoked); err != nil {
			return err
		}
		if revoked {
			return ErrLaunchRevoked
		}
		return errors.New("invalid or consumed launch authorization")
	}
	if err != nil {
		return err
	}
	stamp := now()
	result, err := tx.ExecContext(ctx, `UPDATE launch_authorizations SET state='consumed',consumed_at=$1 WHERE id=$2 AND state='issued'`, stamp, authorizationID)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return errors.New("invalid or consumed launch authorization")
	}
	result, err = tx.ExecContext(ctx, `UPDATE attempts SET state='running',pid=$1,process_identity=$2,started_at=$3,last_heartbeat_at=$4 WHERE id=$5 AND state='authorized'`, pid, processIdentity, stamp, stamp, attemptID)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return ErrExecutionStarted
	}
	result, err = tx.ExecContext(ctx, `UPDATE leases SET state='active',activated_at=$1 WHERE id=$2 AND coordination_epoch=$3 AND state='prepared'`, stamp, leaseID, epoch)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return fmt.Errorf("%w: lease is not prepared", ErrStaleEpoch)
	}
	result, err = tx.ExecContext(ctx, `UPDATE execution_requests SET state='started',started_at=$1 WHERE id=$2 AND state='authorized'`, stamp, executionID)
	if err != nil {
		return err
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return ErrExecutionStarted
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO attempt_processes(attempt_id,role,namespace,rank,pid,process_identity,registered_at,last_seen_at) VALUES($1,'launcher','host',-1,$2,$3,$4,$5)`, attemptID, pid, processIdentity, stamp, stamp); err != nil {
		return err
	}
	if err = appendCoordinationEventTx(ctx, tx, "execution_started", &projectID, "attempt", attemptID, &epoch, map[string]any{"execution_id": executionID, "lease_id": leaseID, "pid": pid, "process_identity": processIdentity}); err != nil {
		return err
	}
	return tx.Commit()
}

func newSecret(prefix string) (string, string, error) { return dbtx.NewSecret(prefix) }

func hashToken(token string) string { return dbtx.HashToken(token) }

func sortResources(resources []ResourceInstance) {
	sort.Slice(resources, func(i, j int) bool { return resources[i].ID < resources[j].ID })
}
