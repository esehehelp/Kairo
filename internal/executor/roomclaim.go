package executor

import (
	"context"
	"fmt"
	"io/fs"
	"path/filepath"
	"time"
)

const (
	sourceUnpackFactor = 4
	roomRetryMost      = 2 * time.Minute
)

func (e *storeWorker) retryWithin(r *round, objectID string, most time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if at, ok := r.retryAt[objectID]; ok && at.After(time.Now().Add(most)) {
		r.retryAt[objectID] = time.Now().Add(most)
	}
}

type roomShort struct {
	store            string
	free, need, held int64
	leave            int64
}

func (r *roomShort) Error() string {
	return fmt.Sprintf("%d bytes free on %s (%d of them being written by Kairo), %d to write, %d to leave free", r.free, r.store, r.held, r.need, r.leave)
}

func bytesSince(dir string, since time.Time) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return nil
		}
		if fi, err := d.Info(); err == nil && fi.ModTime().After(since) {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func roomKey(s servedStore) string {
	if s.decl.Filesystem != "" {
		return s.decl.Node + "|" + s.decl.Filesystem
	}
	return "store|" + s.decl.ID
}

func (e *storeWorker) claimRoom(ctx context.Context, s servedStore, need, leave int64) (func(), error) {
	free := freeOn(ctx, s)
	key := roomKey(s)
	e.mu.Lock()
	defer e.mu.Unlock()
	held := e.claimed[key]
	if free >= 0 && free-held-need < headroom(s, leave) {
		return func() {}, &roomShort{store: s.decl.ID, free: free, need: need, held: held, leave: headroom(s, leave)}
	}
	if e.claimed == nil {
		e.claimed = map[string]int64{}
	}
	e.claimed[key] += need
	released := false
	return func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if !released {
			released = true
			e.claimed[key] -= need
		}
	}, nil
}
