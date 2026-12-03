package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"

	"kairo/internal/id"
)

// EnsureRoom runs a planning pass (planner.go) that may stop what is in a
// waiting finite execution's way where it is going, and only that: the
// leases of persistent executions (Persistent@v1), killed (persistent.go),
// and of the hardware bench, suspended at its next point (origin yield).
// Running finite work is never stopped for waiting work. The fewest such
// leases are chosen; executors receive the kills and the suspend commands
// through normal polling.
//
// It returns the IDs of the suspend commands and the attempts asked to be
// killed that the pass relies on. A repeated call returns the same live
// ones; it never asks twice of an attempt. This method only coordinates
// transfer of execution rights: what runs again after a kill is the
// persistent task's own (it starts again whenever its execution ended).
func (s *Store) EnsureRoom(ctx context.Context, executorID string) ([]string, error) {
	// Nothing waiting: nothing to make room for.
	if work, err := s.planWork(ctx); err != nil || !work {
		return nil, err
	}
	history := s.runHistory(ctx)
	perf := s.nodePerf(ctx) // before the transaction (ReserveNext)
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if ok, err := callerMayPlanTx(ctx, tx, executorID); err != nil || !ok {
		return nil, err
	}
	m, err := loadPlanModel(ctx, tx, s.policy, executorID)
	if err != nil {
		return nil, err
	}
	m.perf = perf
	candidates, err := loadPlanCandidates(ctx, tx, m)
	if err != nil {
		return nil, err
	}
	if err = loadEstimates(ctx, tx, m, candidates, history); err != nil {
		return nil, err
	}
	candidates = settlePending(m, candidates)
	p := newPlanner(m, true)
	var ids []string
	changed := false
	err = p.order(candidates, func(c *planCandidate) (bool, error) {
		placement := p.place(c)
		if len(placement.victims) == 0 {
			return false, nil
		}
		reason := roomFor + c.execution.ID + " (" + c.label + ")"
		suspend := map[string]roomVictim{}
		for _, l := range placement.victims {
			v := roomVictim{executionID: l.executionID, projectID: l.projectID, attemptID: l.attemptID, leaseID: l.id, executorID: l.executorID, nodeID: l.nodeID, epoch: l.epoch}
			if !l.persistent {
				suspend[l.attemptID] = v
				continue
			}
			if l.attemptID == "" {
				continue
			}
			asked, err := requestYieldTerminationTx(ctx, tx, v.attemptID, v.executionID, v.executorID, v.nodeID, reason)
			if err != nil {
				return false, err
			}
			changed = changed || asked
			ids = append(ids, v.attemptID)
		}
		commands, created, err := enqueueYieldSuspendsTx(ctx, tx, c.execution, suspend)
		changed = changed || created
		ids = append(ids, commands...)
		return false, err
	})
	if err != nil {
		return nil, err
	}
	if !changed {
		return ids, nil
	}
	return ids, tx.Commit()
}

type roomVictim struct {
	executionID, projectID, attemptID, leaseID, executorID, nodeID string
	epoch                                                          int64
}

// enqueueYieldSuspendsTx asks each of victims (the hardware bench) to
// suspend for waiting, once: the IDs of their live yield suspend commands,
// and whether any was created now.
func enqueueYieldSuspendsTx(ctx context.Context, tx *sql.Tx, waiting ExecutionRequest, victims map[string]roomVictim) ([]string, bool, error) {
	attemptIDs := make([]string, 0, len(victims))
	for attemptID := range victims {
		attemptIDs = append(attemptIDs, attemptID)
	}
	sort.Strings(attemptIDs)
	commandIDs := make([]string, 0, len(attemptIDs))
	created := false
	for _, attemptID := range attemptIDs {
		victim := victims[attemptID]
		var existingID, existingOrigin, existingState string
		err := tx.QueryRowContext(ctx, `SELECT id,origin,state FROM commands WHERE attempt_id=$1 AND kind='suspend' ORDER BY created_at LIMIT 1`, attemptID).Scan(&existingID, &existingOrigin, &existingState)
		if err == nil {
			if existingOrigin == "yield" && existingState != "rejected" {
				commandIDs = append(commandIDs, existingID)
			}
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, false, err
		}
		commandID, stamp := id.New("cmd"), now()
		reason := "finite execution waiting for its device: " + waiting.ID
		if _, err = tx.ExecContext(ctx, `INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'suspend','yield',$6,'pending',$7,$8)`, commandID, victim.executionID, victim.attemptID, victim.leaseID, victim.epoch, reason, stamp, stamp); err != nil {
			return nil, false, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "suspend_requested", &victim.projectID, "command", commandID, &victim.epoch, map[string]any{"execution_id": victim.executionID, "attempt_id": victim.attemptID, "lease_id": victim.leaseID, "origin": "yield", "reason": reason, "waiting_execution_id": waiting.ID}); err != nil {
			return nil, false, err
		}
		commandIDs = append(commandIDs, commandID)
		created = true
	}
	return commandIDs, created, nil
}
