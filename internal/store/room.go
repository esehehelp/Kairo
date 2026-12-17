package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"

	"kairo/internal/id"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
)

func (s *Store) EnsureRoomAll(ctx context.Context) ([]string, error) {
	return s.EnsureRoom(ctx, "")
}

func (s *Store) EnsureRoom(ctx context.Context, executorID string) ([]string, error) {
	settled := s.passThrottle <= 0 || time.Since(time.Unix(0, s.lastRoom.Load())) >= idlePassInterval
	if work, err := s.planWork(ctx, executorID, settled, s.roomEvent.Load()); err != nil || !work {
		return nil, err
	}
	event, err := s.lastEvent(ctx)
	if err != nil {
		return nil, err
	}
	s.lastRoom.Store(time.Now().UnixNano())
	s.roomEvent.Store(event)
	history := s.runHistory(ctx)
	perf := s.nodePerf(ctx)
	var ids []string
	err = dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		ids, err = s.makeRoomTx(ctx, tx, executorID, history, perf)
		return err
	})
	return ids, err
}

func (s *Store) makeRoomTx(ctx context.Context, tx *sql.Tx, executorID string, history *runHistory, perf *nodePerf) ([]string, error) {
	if executorID != "" {
		if ok, err := callerMayPlanTx(ctx, tx, executorID); err != nil || !ok {
			return nil, err
		}
	}
	ctx = withRoomsMemo(data.WithPassMemo(ctx))
	m, err := loadPlanModel(ctx, tx, s.policy, executorID)
	if err != nil {
		return nil, err
	}
	m.perf = perf
	m.secretKeyID = s.secretKeyIDOrEmpty()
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
			if _, err := requestYieldTerminationTx(ctx, tx, v.attemptID, v.executionID, v.executorID, v.nodeID, yieldForRoom, reason); err != nil {
				return false, err
			}
			ids = append(ids, v.attemptID)
		}
		commands, _, err := enqueueYieldSuspendsTx(ctx, tx, c.execution, suspend)
		ids = append(ids, commands...)
		return false, err
	})
	return ids, err
}

type roomVictim struct {
	executionID, projectID, attemptID, leaseID, executorID, nodeID string
	epoch                                                          int64
}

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
		if waiting.PersistentStrong {
			reason = "strong persistent execution waiting for its device: " + waiting.ID
		}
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
