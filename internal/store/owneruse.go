package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const ClaimOwnerUse = "owner_use"

const ownerUseHold = 10 * time.Minute

const ownerUseNow = 90 * time.Second

const manualOwnerPrefix = "owner-manual-"

var ErrOwnerUseRefused = errors.New("owner use refused")

type OwnerUseRequest struct {
	GPUs  []string `json:"gpus,omitempty"`
	CPU   bool     `json:"cpu,omitempty"`
	RAM   bool     `json:"ram,omitempty"`
	Until string   `json:"until,omitempty"`
	Actor string   `json:"actor,omitempty"`
}

type OwnerUse struct {
	ResourceID string `json:"resource_id"`
	Kind       string `json:"kind"`
	Identity   string `json:"identity"`
	Until      string `json:"until,omitempty"`
}

func (s *Store) UseNodeAsOwner(ctx context.Context, node string, req OwnerUseRequest) ([]OwnerUse, error) {
	if req.Until != "" {
		until, err := time.Parse(time.RFC3339Nano, req.Until)
		if err != nil {
			return nil, fmt.Errorf("%w: until %q is no RFC 3339 time", ErrOwnerUseRefused, req.Until)
		}
		if !until.After(time.Now()) {
			return nil, fmt.Errorf("%w: until %s has passed", ErrOwnerUseRefused, req.Until)
		}
		req.Until = until.UTC().Format(time.RFC3339Nano)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var exists bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM nodes WHERE id=$1)`, node).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("%w: node %s", ErrNotFound, node)
	}
	all := len(req.GPUs) == 0 && !req.CPU && !req.RAM
	var uses []OwnerUse
	gpus := map[string]bool{}
	err = eachRow(ctx, tx, `SELECT id,kind,stable_identity FROM resource_instances WHERE node_id=$1 AND kind IN('gpu','cpu','ram') AND admin_state='enabled' ORDER BY kind,id`, []any{node}, func(rows *sql.Rows) error {
		var u OwnerUse
		if err := rows.Scan(&u.ResourceID, &u.Kind, &u.Identity); err != nil {
			return err
		}
		if u.Kind == "gpu" {
			gpus[u.Identity] = true
		}
		if all || u.Kind == "gpu" && slices.Contains(req.GPUs, u.Identity) || u.Kind == "cpu" && req.CPU || u.Kind == "ram" && req.RAM {
			u.Until = req.Until
			uses = append(uses, u)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, g := range req.GPUs {
		if !gpus[g] {
			return nil, fmt.Errorf("%w: node %s reports no GPU %s", ErrOwnerUseRefused, node, g)
		}
	}
	if len(uses) == 0 {
		return nil, fmt.Errorf("%w: node %s reports none of the resources named", ErrOwnerUseRefused, node)
	}
	t := now()
	evidence, err := json.Marshal(map[string]string{"source": "manual", "actor": req.Actor, "until": req.Until})
	if err != nil {
		return nil, err
	}
	for _, u := range uses {
		if _, err = tx.ExecContext(ctx, `INSERT INTO external_claims(id,resource_id,claim_kind,evidence_json,first_observed_at,last_observed_at) VALUES($1,$2,$3,$4,$5,$6)
			ON CONFLICT(id) DO UPDATE SET evidence_json=excluded.evidence_json,last_observed_at=excluded.last_observed_at,
			first_observed_at=CASE WHEN external_claims.cleared_at IS NOT NULL THEN excluded.first_observed_at ELSE external_claims.first_observed_at END,cleared_at=NULL`,
			manualOwnerPrefix+u.ResourceID, u.ResourceID, ClaimOwnerUse, string(evidence), t, t); err != nil {
			return nil, err
		}
	}
	if err = appendCoordinationEventTx(ctx, tx, "owner_use_set", nil, "node", node, nil, map[string]any{"resources": uses, "until": req.Until, "actor": req.Actor}); err != nil {
		return nil, err
	}
	return uses, tx.Commit()
}

func (s *Store) OwnerDone(ctx context.Context, node, actor string) (int, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE external_claims SET cleared_at=$1 WHERE cleared_at IS NULL AND claim_kind=$2 AND starts_with(id,$3)
		AND resource_id IN(SELECT id FROM resource_instances WHERE node_id=$4)`, now(), ClaimOwnerUse, manualOwnerPrefix, node)
	if err != nil {
		return 0, err
	}
	n, _ := result.RowsAffected()
	if err = appendCoordinationEventTx(ctx, tx, "owner_use_done", nil, "node", node, nil, map[string]any{"ended": n, "actor": actor}); err != nil {
		return 0, err
	}
	return int(n), tx.Commit()
}

const yieldableAttempt = `l.state='active' AND a.state='running' AND (e.persistent AND NOT e.persistent_strong OR e.checkpointable AND e.preemptible)
	AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.attempt_id=a.id AND c.kind='suspend' AND c.state<>'rejected')
	AND NOT EXISTS(SELECT 1 FROM yield_terminations y WHERE y.attempt_id=a.id)`

const manualOwnerYieldableAttempt = `l.state='active' AND a.state='running' AND (e.persistent OR e.checkpointable AND e.preemptible)
	AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.attempt_id=a.id AND c.kind='suspend' AND c.state<>'rejected')
	AND NOT EXISTS(SELECT 1 FROM yield_terminations y WHERE y.attempt_id=a.id)`

func ownerClaimHoldsTx(ctx context.Context, tx *sql.Tx, claimID string) (bool, error) {
	t := time.Now().UTC()
	var holds bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM external_claims WHERE id=$1 AND claim_kind=$2 AND cleared_at IS NULL AND CASE WHEN starts_with(id,$3)
		THEN COALESCE(evidence_json::jsonb->>'until','')='' OR (evidence_json::jsonb->>'until')::timestamptz>=$4::timestamptz
		ELSE last_observed_at::timestamptz>=$5::timestamptz END)`,
		claimID, ClaimOwnerUse, manualOwnerPrefix, t.Format(time.RFC3339Nano), t.Add(-ownerUseNow).Format(time.RFC3339Nano)).Scan(&holds)
	return holds, err
}

func (s *Store) giveWay(ctx context.Context, attemptID, origin, reason, claimID string) error {
	var persistent bool
	var executionID string
	if err := s.db.QueryRowContext(ctx, `SELECT e.persistent,e.id FROM attempts a JOIN execution_requests e ON e.id=a.execution_id WHERE a.id=$1`, attemptID).Scan(&persistent, &executionID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if persistent {
		return s.killPersistent(ctx, attemptID, executionID, origin, reason, claimID)
	}
	_, err := s.enqueueSuspend(ctx, attemptID, origin, reason, claimID)
	return err
}

const givingWayOn = `(EXISTS(SELECT 1 FROM commands c JOIN attempts a ON a.id=c.attempt_id JOIN executors x ON x.id=a.executor_id
	WHERE c.kind='suspend' AND c.origin=$1 AND c.state<>'rejected' AND x.node_id=$2 AND c.created_at::timestamptz>$3::timestamptz
	AND (a.state IN('authorized','running','quiescing') OR a.exited_at IS NOT NULL AND a.exited_at::timestamptz>=$4::timestamptz))
	OR EXISTS(SELECT 1 FROM yield_terminations y JOIN attempts a ON a.id=y.attempt_id WHERE y.node_id=$2 AND y.requested_at::timestamptz>$3::timestamptz
	AND (a.state IN('authorized','running','quiescing') OR a.exited_at IS NOT NULL AND a.exited_at::timestamptz>=$4::timestamptz)))`

func ownerUseClearable(id, lastObserved string, now time.Time) bool {
	if strings.HasPrefix(id, manualOwnerPrefix) {
		return false
	}
	last, err := time.Parse(time.RFC3339Nano, lastObserved)
	return err != nil || now.Sub(last) >= ownerUseHold
}

func (s *Store) ReconcileOwnerUse(ctx context.Context) (int, error) {
	t := time.Now().UTC()
	const ended = `claim_kind=$1 AND cleared_at IS NULL AND (
		starts_with(id,$2) AND COALESCE(evidence_json::jsonb->>'until','')<>'' AND (evidence_json::jsonb->>'until')::timestamptz<$3::timestamptz
		OR NOT starts_with(id,$2) AND last_observed_at::timestamptz<$4::timestamptz)`
	endedArgs := []any{ClaimOwnerUse, manualOwnerPrefix, t.Format(time.RFC3339Nano), t.Add(-ownerUseHold).Format(time.RFC3339Nano)}
	var due bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM external_claims WHERE `+ended+`)`, endedArgs...).Scan(&due); err != nil {
		return 0, err
	}
	if due {
		if _, err := s.exec(ctx, `UPDATE external_claims SET cleared_at=$5 WHERE `+ended, append(endedArgs, t.Format(time.RFC3339Nano))...); err != nil {
			return 0, err
		}
	}
	type use struct {
		id, resource, kind, node string
		manual                   bool
	}
	var uses []use
	err := eachRow(ctx, s.db, `SELECT c.id,c.resource_id,r.kind,r.node_id FROM external_claims c JOIN resource_instances r ON r.id=c.resource_id
		WHERE c.claim_kind=$1 AND c.cleared_at IS NULL AND (starts_with(c.id,$2) OR c.last_observed_at::timestamptz>=$3::timestamptz) ORDER BY c.first_observed_at,c.id`,
		[]any{ClaimOwnerUse, manualOwnerPrefix, t.Add(-ownerUseNow).Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
			var u use
			if err := rows.Scan(&u.id, &u.resource, &u.kind, &u.node); err != nil {
				return err
			}
			u.manual = strings.HasPrefix(u.id, manualOwnerPrefix)
			uses = append(uses, u)
			return nil
		})
	if err != nil || len(uses) == 0 {
		return 0, err
	}
	asked := 0
	seen := map[string]bool{}
	var errs []error
	for _, u := range uses {
		yieldable := yieldableAttempt
		if u.manual {
			yieldable = manualOwnerYieldableAttempt
		}
		var targets []string
		switch u.kind {
		case "gpu":
			err = eachRow(ctx, s.db, `SELECT DISTINCT a.id FROM lease_items li JOIN leases l ON l.id=li.lease_id JOIN attempts a ON a.id=l.attempt_id JOIN execution_requests e ON e.id=a.execution_id
				WHERE li.resource_id IN `+sameDevice("$1")+` AND `+yieldable+` ORDER BY a.id`, []any{u.resource}, func(rows *sql.Rows) error {
				var id string
				if err := rows.Scan(&id); err != nil {
					return err
				}
				targets = append(targets, id)
				return nil
			})
		case "cpu", "ram":
			if !u.manual {
				var inFlight bool
				if err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM commands c JOIN attempts a ON a.id=c.attempt_id JOIN executors x ON x.id=a.executor_id
					WHERE c.kind='suspend' AND c.origin=$1 AND c.state IN('pending','accepted','checkpointing') AND x.node_id=$2)
					OR EXISTS(SELECT 1 FROM yield_terminations y WHERE y.state='pending' AND y.node_id=$2)`, ClaimOwnerUse, u.node).Scan(&inFlight); err != nil {
					errs = append(errs, fmt.Errorf("owner use %s: %w", u.id, err))
					continue
				}
				if inFlight {
					continue
				}
			}
			err = eachRow(ctx, s.db, `SELECT a.id FROM leases l JOIN attempts a ON a.id=l.attempt_id JOIN execution_requests e ON e.id=a.execution_id
				JOIN executors x ON x.id=l.executor_id LEFT JOIN attempt_usage u ON u.attempt_id=a.id
				WHERE x.node_id=$1 AND `+yieldable+`
				ORDER BY (e.persistent AND NOT e.persistent_strong) DESC,e.persistent DESC,CASE WHEN $2='ram' THEN COALESCE(u.ram_held_bytes,u.ram_bytes,0) ELSE COALESCE(u.cpu_millis,0) END DESC,a.id`, []any{u.node, u.kind}, func(rows *sql.Rows) error {
				var id string
				if err := rows.Scan(&id); err != nil {
					return err
				}
				targets = append(targets, id)
				return nil
			})
			if !u.manual && len(targets) > 1 {
				targets = targets[:1]
			}
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("owner use %s: %w", u.id, err))
			continue
		}
		for _, attemptID := range targets {
			if seen[attemptID] {
				continue
			}
			seen[attemptID] = true
			reason := fmt.Sprintf("its owner uses %s %s on node %s", u.kind, u.resource, u.node)
			if err := s.giveWay(ctx, attemptID, ClaimOwnerUse, reason, u.id); err != nil {
				if errors.Is(err, ErrNotFound) {
					continue
				}
				errs = append(errs, fmt.Errorf("suspend %s: %w", attemptID, err))
				continue
			}
			asked++
		}
	}
	return asked, errors.Join(errs...)
}
