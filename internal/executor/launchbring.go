package executor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"kairo/internal/sourcesnap"
	"kairo/internal/store"
)

const bringSourcesTimeout = 30 * time.Minute

type sourcesBring struct {
	reservation *store.Reservation
	launch      *store.Launch
	cancel      context.CancelFunc
	calledOff   string
	done        bool
	err         error
}

func (e *storeWorker) sourceHere(src *store.LaunchSource, storeID string) bool {
	if !sourcesnap.ValidID(src.ID) {
		return false
	}
	s := e.sourceStore(storeID)
	if s == nil {
		return false
	}
	dir, err := openSourcesDir(s.decl.Root, false)
	if err != nil {
		return false
	}
	defer dir.Close()
	for _, name := range []string{src.ID, src.ID + stateSuffix} {
		if _, err := dir.Lstat(name); err != nil {
			return false
		}
	}
	return true
}

func (e *storeWorker) sourcesToBring(launch *store.Launch) []*store.LaunchSource {
	var out []*store.LaunchSource
	for _, src := range []*store.LaunchSource{launch.Source, streamSourceOf(launch)} {
		if src != nil && !e.sourceHere(src, launch.Store) {
			out = append(out, src)
		}
	}
	return out
}

func (e *Local) launchOnceBrought(ctx context.Context, reservation *store.Reservation, launch *store.Launch) {
	missing := e.storeWork().sourcesToBring(launch)
	if len(missing) == 0 {
		e.launchAuthorized(launch)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, bringSourcesTimeout)
	b := &sourcesBring{reservation: reservation, launch: launch, cancel: cancel}
	e.mu.Lock()
	if e.bringing == nil {
		e.bringing = map[string]*sourcesBring{}
	}
	e.bringing[launch.Lease.ID] = b
	e.mu.Unlock()
	go func() {
		defer cancel()
		err := errors.New("bringing its code snapshot panicked")
		e.runGuarded(ctx, "bring-sources", func(ctx context.Context) {
			err = nil
			for _, src := range missing {
				if _, bringErr := e.storeWork().ensureSource(ctx, src, launch.Store); bringErr != nil {
					err = fmt.Errorf("code snapshot %s: %w", src.ID, bringErr)
					return
				}
			}
		})
		e.mu.Lock()
		b.done, b.err = true, err
		e.mu.Unlock()
	}()
}

func (e *Local) callOffBring(attemptID, why string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, b := range e.bringing {
		if b.launch.Attempt.ID == attemptID && b.calledOff == "" {
			b.calledOff = why
			b.cancel()
		}
	}
}

func (e *Local) launchBrought(ctx context.Context) {
	e.mu.Lock()
	var ended []*sourcesBring
	for _, b := range e.bringing {
		if b.done {
			ended = append(ended, b)
		}
	}
	e.mu.Unlock()
	for _, b := range ended {
		e.launchBroughtOne(ctx, b)
		e.mu.Lock()
		delete(e.bringing, b.launch.Lease.ID)
		e.mu.Unlock()
	}
}

func (e *Local) launchBroughtOne(ctx context.Context, b *sourcesBring) {
	id := b.launch.Attempt.ID
	e.mu.Lock()
	why := b.calledOff
	e.mu.Unlock()
	if why != "" {
		e.Logger.Info("launch called off", "attempt_id", id, "reason", why)
		e.abandonReservation(b.launch.Lease, b.launch.Resources, "launch called off: "+why, id, nil)
		return
	}
	if b.err != nil {
		e.launchNotStarted(b.launch, b.err)
		return
	}
	launch, err := e.authorize(ctx, b.reservation)
	if err != nil {
		e.Logger.Info("launch called off", "attempt_id", id, "reason", err)
		e.abandonReservation(b.launch.Lease, b.launch.Resources, "launch not authorized once its code snapshot was brought: "+err.Error(), id, nil)
		return
	}
	e.launchAuthorized(launch)
}
