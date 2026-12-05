package executor

import (
	"context"
	"errors"
	"time"

	"kairo/internal/store"
)

const (
	usageInterval = 15 * time.Second
	usageTimeout  = 15 * time.Second
	cpuWindow     = 10 * time.Minute
)

type usageState struct {
	pid      int
	identity string
	written  int64
	cpuNanos int64
	cpuRead  time.Time
	cpuMeans []cpuMean
	cpuSince time.Time

	last store.AttemptUsage

	cpuPeak    int64
	cpuSampled bool
	cpuTime    int64
	cpuCovered int64
	shareRead  time.Time
}

type cpuMean struct {
	at     time.Time
	millis int64
}

type usageTarget struct {
	attemptID string
	pid       int
	identity  string
}

type usageSample struct {
	ram, written        *int64
	cpuNanos, cpuMillis *int64
}

var errProcessGone = errors.New("process is gone")

func (e *Local) trackUsage(attemptID string, pid int, identity string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.usage == nil {
		e.usage = map[string]*usageState{}
	}
	e.usage[attemptID] = &usageState{pid: pid, identity: identity}
}

func (e *Local) untrackUsage(attemptID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.usage, attemptID)
}

func (e *Local) sampleUsage(ctx context.Context) {
	e.mu.Lock()
	if e.usageRunning || len(e.usage) == 0 || time.Since(e.usageSampled) < usageInterval {
		e.mu.Unlock()
		return
	}
	targets := make([]usageTarget, 0, len(e.usage))
	for attemptID, u := range e.usage {
		targets = append(targets, usageTarget{attemptID: attemptID, pid: u.pid, identity: u.identity})
	}
	e.usageRunning, e.usageSampled = true, time.Now()
	e.mu.Unlock()
	go func() {
		defer func() {
			e.mu.Lock()
			e.usageRunning = false
			e.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(ctx, usageTimeout)
		defer cancel()
		sample := e.usageSampler
		if sample == nil {
			sample = e.backend().sample
		}
		samples := sample(ctx, targets)
		at := time.Now()
		for _, t := range targets {
			usage, tracked := e.account(t.attemptID, samples[t.attemptID], at)
			if !tracked {
				continue
			}
			if err := e.Store.RecordAttemptUsage(ctx, t.attemptID, usage); err != nil && !errors.Is(err, store.ErrNotFound) {
				e.Logger.Warn("attempt usage not recorded", "attempt_id", t.attemptID, "error", err)
			}
			if streams := e.streamStatuses(t.attemptID); len(streams) > 0 {
				if err := e.Store.RecordAttemptStreams(ctx, t.attemptID, streams); err != nil && !errors.Is(err, store.ErrNotFound) {
					e.Logger.Warn("attempt streams not recorded", "attempt_id", t.attemptID, "error", err)
				}
			}
		}
	}()
}

func (e *Local) account(attemptID string, s usageSample, at time.Time) (store.AttemptUsage, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	u := e.usage[attemptID]
	if u == nil {
		return store.AttemptUsage{}, false
	}
	report := store.AttemptUsage{RAMBytes: s.ram, CPUMillis: u.cpu(s, at)}
	if u.cpuSampled {
		peak := u.cpuPeak
		report.CPUPeakMillis = &peak
	}
	if u.cpuCovered > 0 {
		taken, covered := u.cpuTime, u.cpuCovered
		report.CPUTimeMillis, report.CPUCoveredMillis = &taken, &covered
	}
	if s.written != nil {
		u.written = max(u.written, *s.written)
		written := u.written
		report.DiskWrittenBytes = &written
	}
	if current, peak, ok := readRAMHeld(e.containerDir(attemptID)); ok {
		report.RAMHeldBytes, report.RAMHeldPeakBytes = &current, &peak
	}
	u.last = report
	return report, true
}

func (e *Local) recordRAMHeldAtExit(attemptID string, last store.AttemptUsage) {
	current, peak, ok := readRAMHeld(e.containerDir(attemptID))
	if !ok {
		return
	}
	last.RAMHeldBytes, last.RAMHeldPeakBytes = &current, &peak
	ctx, cancel := context.WithTimeout(context.Background(), usageTimeout)
	defer cancel()
	if err := e.Store.RecordAttemptUsage(ctx, attemptID, last); err != nil && !errors.Is(err, store.ErrNotFound) {
		e.Logger.Warn("attempt's held RAM not recorded at its exit", "attempt_id", attemptID, "error", err)
	}
}

func (e *Local) lastUsage(attemptID string) store.AttemptUsage {
	e.mu.Lock()
	defer e.mu.Unlock()
	if u := e.usage[attemptID]; u != nil {
		return u.last
	}
	return store.AttemptUsage{}
}

func (u *usageState) cpu(s usageSample, at time.Time) *int64 {
	switch {
	case s.cpuNanos != nil:
		taken, since := *s.cpuNanos, u.cpuRead
		previous := u.cpuNanos
		u.cpuNanos, u.cpuRead = taken, at
		switch {
		case since.IsZero():
		case taken < previous || !at.After(since):
			u.cpuMeans, u.cpuSince = nil, time.Time{}
		default:
			u.addCPU(since, at, (taken-previous)*1000/at.Sub(since).Nanoseconds())
			u.addCPUTime((taken-previous)/int64(time.Millisecond), at.Sub(since).Milliseconds())
		}
	case s.cpuMillis != nil:
		u.addCPU(at, at, *s.cpuMillis)
		if !u.shareRead.IsZero() && at.After(u.shareRead) {
			span := at.Sub(u.shareRead).Milliseconds()
			u.addCPUTime(max(*s.cpuMillis, 0)*span/1000, span)
		}
		u.shareRead = at
	}
	for len(u.cpuMeans) > 0 && at.Sub(u.cpuMeans[0].at) > cpuWindow {
		u.cpuMeans = u.cpuMeans[1:]
	}
	if len(u.cpuMeans) == 0 {
		u.cpuSince = time.Time{}
		return nil
	}
	if at.Sub(u.cpuSince) < cpuWindow {
		return nil
	}
	most := int64(0)
	for _, m := range u.cpuMeans {
		most = max(most, m.millis)
	}
	return &most
}

func (u *usageState) addCPU(since, at time.Time, millis int64) {
	if u.cpuSince.IsZero() {
		u.cpuSince = since
	}
	u.cpuMeans = append(u.cpuMeans, cpuMean{at: at, millis: max(millis, 0)})
	u.cpuPeak, u.cpuSampled = max(u.cpuPeak, millis), true
}

func (u *usageState) addCPUTime(taken, span int64) {
	if span <= 0 {
		return
	}
	u.cpuTime += max(taken, 0)
	u.cpuCovered += span
}

func sumTree(pids []int, ram, written func(int) (int64, error)) usageSample {
	var ramTotal, writtenTotal int64
	ramKnown, writtenKnown := true, written != nil
	for _, pid := range pids {
		if ramKnown {
			n, err := ram(pid)
			if errors.Is(err, errProcessGone) {
				continue
			}
			ramTotal, ramKnown = ramTotal+n, err == nil
		}
		if writtenKnown {
			n, err := written(pid)
			if errors.Is(err, errProcessGone) {
				continue
			}
			writtenTotal, writtenKnown = writtenTotal+n, err == nil
		}
	}
	var s usageSample
	if ramKnown {
		s.ram = &ramTotal
	}
	if writtenKnown {
		s.written = &writtenTotal
	}
	return s
}
