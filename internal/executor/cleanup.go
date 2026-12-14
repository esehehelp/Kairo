package executor

import (
	"context"
	"errors"
	"io"
	"net"
	"os/exec"
	"time"

	"kairo/internal/store"
)

type pendingCleanup struct {
	lease     store.Lease
	resources []store.ResourceInstance
	reason    string
	attemptID string
	tree      *processTree
	retryAt   time.Time
}

const (
	cleanupRetryInterval    = 5 * time.Second
	unlaunchedSweepInterval = 30 * time.Second
	unlaunchedMinAge        = 30 * time.Second
	launchRetries           = 3
)

func (e *Local) abandonReservation(lease store.Lease, resources []store.ResourceInstance, reason, attemptID string, tree *processTree) {
	c := pendingCleanup{lease: lease, resources: resources, reason: reason, attemptID: attemptID, tree: tree}
	if e.tryCleanup(context.Background(), &c) {
		return
	}
	c.retryAt = time.Now().Add(cleanupRetryInterval)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingCleanups == nil {
		e.pendingCleanups = map[string]pendingCleanup{}
	}
	e.pendingCleanups[lease.ID] = c
}

func (e *Local) tryCleanup(ctx context.Context, c *pendingCleanup) bool {
	if c.tree != nil {
		if alive, err := e.treeAlive(ctx, *c.tree); err != nil || alive {
			if killErr := e.killTree(ctx, *c.tree); killErr != nil {
				err = errors.Join(err, killErr)
			}
			e.Logger.Warn("unactivated launch still has processes; its reservation is kept", "lease_id", c.lease.ID, "attempt_id", c.attemptID, "error", err)
			return false
		}
		c.tree.handle.close()
		c.tree = nil
	}
	err := e.cleanupReservation(ctx, c.lease, c.resources, c.reason)
	if err == nil {
		return true
	}
	if errors.Is(err, store.ErrStaleEpoch) || errors.Is(err, store.ErrNotFound) {
		if c.attemptID == "" {
			return true
		}
		termErr := e.Store.RecordTerminal(ctx, c.attemptID, c.lease.ID, c.lease.CoordinationEpoch, -1, "launch_failed")
		if termErr == nil || errors.Is(termErr, store.ErrStaleEpoch) || errors.Is(termErr, store.ErrNotFound) {
			return true
		}
		err = termErr
	}
	e.Logger.Warn("reservation cleanup failed; retrying", "lease_id", c.lease.ID, "error", err)
	return false
}

func (e *Local) retryCleanups(ctx context.Context) {
	e.retryStops()
	now := time.Now()
	e.mu.Lock()
	var due []pendingCleanup
	for _, c := range e.pendingCleanups {
		if !now.Before(c.retryAt) {
			due = append(due, c)
		}
	}
	e.mu.Unlock()
	for _, c := range due {
		done := e.tryCleanup(ctx, &c)
		e.mu.Lock()
		if done {
			delete(e.pendingCleanups, c.lease.ID)
		} else {
			c.retryAt = time.Now().Add(cleanupRetryInterval)
			e.pendingCleanups[c.lease.ID] = c
		}
		e.mu.Unlock()
	}
}

func (e *Local) sweepUnlaunched(ctx context.Context) {
	if time.Since(e.lastUnlaunchedSweep) < unlaunchedSweepInterval {
		return
	}
	e.lastUnlaunchedSweep = time.Now()
	leases, err := e.Store.ListUnlaunchedLeases(ctx, e.ID, unlaunchedMinAge)
	if err != nil {
		if !e.unlaunchedSweepFailing {
			e.Logger.Warn("cannot list unlaunched leases", "executor_id", e.ID, "error", err)
		}
		e.unlaunchedSweepFailing = true
		return
	}
	e.unlaunchedSweepFailing = false
	for _, u := range leases {
		e.mu.Lock()
		_, held := e.pendingGang[u.Lease.ID]
		_, cleaning := e.pendingCleanups[u.Lease.ID]
		_, bringing := e.bringing[u.Lease.ID]
		e.mu.Unlock()
		if bringing && u.Lease.State == "revocation_requested" {
			e.callOffBring(u.AttemptID, "its lease is to be revoked")
		}
		if held || cleaning || bringing {
			continue
		}
		e.Logger.Warn("releasing a reservation this executor does not hold (its answer never arrived)", "lease_id", u.Lease.ID, "execution_id", u.Lease.ExecutionID, "state", u.Lease.State)
		e.abandonReservation(u.Lease, u.Resources, "reservation its executor never received", u.AttemptID, nil)
	}
}

func (e *Local) authorize(ctx context.Context, reservation *store.Reservation) (*store.Launch, error) {
	var launch *store.Launch
	err := e.retryUnanswered(ctx, func() error {
		var callErr error
		launch, callErr = e.Store.AuthorizeLaunch(ctx, reservation)
		return callErr
	})
	return launch, err
}

func (e *Local) retryUnanswered(ctx context.Context, call func() error) error {
	delay := e.RetryDelay
	if delay <= 0 {
		delay = time.Second
	}
	var err error
	for i := 0; i < launchRetries; i++ {
		if err = call(); err == nil || !unanswered(err) {
			return err
		}
		if i == launchRetries-1 {
			break
		}
		e.Logger.Warn("coordination call got no answer; asking again", "error", err, "retry_in", delay.String())
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay *= 2
	}
	return err
}

func unanswered(err error) bool {
	var status interface{ HTTPStatus() int }
	var netErr net.Error
	switch {
	case errors.As(err, &status):
		return status.HTTPStatus() >= 500
	case errors.As(err, &netErr), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, context.DeadlineExceeded):
		return true
	}
	return false
}

const unactivatedKillWait = 10 * time.Second

func (e *Local) killUnactivated(launch *store.Launch, cmd *exec.Cmd, tree *treeHandle, identity string) {
	t := processTree{attemptID: launch.Attempt.ID}
	t.pid, t.identity, t.handle, t.group = cmd.Process.Pid, identity, tree, cmd.Process.Pid
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := e.killTree(ctx, t); err != nil {
		e.Logger.Warn("process tree of an unactivated launch not killed", "attempt_id", launch.Attempt.ID, "error", err)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	t.pid = 0
	for deadline := time.Now().Add(unactivatedKillWait); ; {
		alive, err := e.treeAlive(ctx, t)
		if err == nil && !alive {
			tree.close()
			return
		}
		if time.Now().After(deadline) {
			e.Logger.Warn("unactivated launch still has processes after the kill; its reservation is kept until they are gone", "attempt_id", launch.Attempt.ID, "error", err)
			e.mu.Lock()
			if e.leftovers == nil {
				e.leftovers = map[string]processTree{}
			}
			e.leftovers[launch.Attempt.ID] = t
			e.mu.Unlock()
			return
		}
		time.Sleep(500 * time.Millisecond)
		_ = e.killTree(ctx, t)
	}
}

func (e *Local) takeLeftover(attemptID string) *processTree {
	e.mu.Lock()
	defer e.mu.Unlock()
	t, ok := e.leftovers[attemptID]
	if !ok {
		return nil
	}
	delete(e.leftovers, attemptID)
	return &t
}
