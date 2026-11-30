package executor

import (
	"context"
	"errors"
	"time"

	"kairo/internal/store"
)

// Attempt usage: what the process tree of each attempt this executor runs
// takes up, RAM in use, bytes written and the CPU it took lately, for
// admission to count a lease's reservation once, and its CPU as taken
// (store.RecordAttemptUsage). A round of samples runs beside the tick, at
// most every usageInterval and never two at once, so a slow or hung read
// cannot hold the tick. What cannot be read is reported as unknown
// (admission then counts the whole reservation as still to come), never
// guessed.
//
// CPU is the most of the means between samples (from the CPU time its
// container took, or the share its runtime says it takes) over the last
// cpuWindow, reported once the samples cover a whole window: a run that
// has just started, or that this agent has just adopted, may not have
// shown yet what it takes.

const (
	// usageInterval spaces out the rounds of usage samples.
	usageInterval = 15 * time.Second
	// usageTimeout bounds one round: its samples and its reports.
	usageTimeout = 15 * time.Second
	// cpuWindow is how far back the CPU an attempt reports looks.
	cpuWindow = 10 * time.Minute
)

// usageState is what the executor keeps of a running attempt for sampling:
// its launcher, the most bytes written seen so far (a tree's live
// processes write less once some of them have exited) and its CPU.
type usageState struct {
	pid      int
	identity string
	written  int64
	// cpuNanos and cpuRead: the CPU time its container had taken at the
	// last sample that said, and when (zero: none yet); cpuMeans: the CPU
	// it took between samples within cpuWindow; cpuSince: when they began.
	cpuNanos int64
	cpuRead  time.Time
	cpuMeans []cpuMean
	cpuSince time.Time
}

// cpuMean is the CPU an attempt took up to a sample, in millicores.
type cpuMean struct {
	at     time.Time
	millis int64
}

// usageTarget is one attempt to sample: its launcher (pid and creation
// identity) and, on Windows, a duplicate of its job object handle (closed
// after the round).
type usageTarget struct {
	attemptID string
	pid       int
	identity  string
}

// usageSample is what one attempt's tree uses; nil is not known. cpuNanos
// is the CPU time its container has taken in all (Incus); cpuMillis the
// CPU it takes now, in millicores (wslc).
type usageSample struct {
	ram, written        *int64
	cpuNanos, cpuMillis *int64
}

// errProcessGone is a process that exited while it was being read: it is
// left out of its tree's totals.
var errProcessGone = errors.New("process is gone")

// trackUsage starts sampling a launched attempt.
func (e *Local) trackUsage(attemptID string, pid int, identity string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.usage == nil {
		e.usage = map[string]*usageState{}
	}
	e.usage[attemptID] = &usageState{pid: pid, identity: identity}
}

// untrackUsage stops sampling an attempt whose launcher has exited.
func (e *Local) untrackUsage(attemptID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.usage, attemptID)
}

// sampleUsage starts a round of usage samples of this executor's running
// attempts when one is due and none is running, and returns at once.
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
				continue // exited during the round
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

// account folds a sample taken at at into what the executor keeps of the
// attempt: what to report (its bytes written the most seen so far, its CPU
// over cpuWindow), and whether the attempt is still tracked.
func (e *Local) account(attemptID string, s usageSample, at time.Time) (store.AttemptUsage, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	u := e.usage[attemptID]
	if u == nil {
		return store.AttemptUsage{}, false
	}
	report := store.AttemptUsage{RAMBytes: s.ram, CPUMillis: u.cpu(s, at)}
	if s.written != nil {
		u.written = max(u.written, *s.written)
		written := u.written
		report.DiskWrittenBytes = &written
	}
	return report, true
}

// cpu folds a sample's CPU into the attempt's window and returns the most it
// took over it, nil until the means cover a whole window. A sample without
// CPU adds nothing (a mean from CPU time covers the gap); a CPU time that
// went back starts the window again.
func (u *usageState) cpu(s usageSample, at time.Time) *int64 {
	switch {
	case s.cpuNanos != nil:
		taken, since := *s.cpuNanos, u.cpuRead
		previous := u.cpuNanos
		u.cpuNanos, u.cpuRead = taken, at
		switch {
		case since.IsZero():
			// the first reading: a mean needs two
		case taken < previous || !at.After(since):
			u.cpuMeans, u.cpuSince = nil, time.Time{}
		default:
			u.addCPU(since, at, (taken-previous)*1000/at.Sub(since).Nanoseconds())
		}
	case s.cpuMillis != nil:
		u.addCPU(at, at, *s.cpuMillis)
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

// addCPU adds the mean CPU taken from since to at.
func (u *usageState) addCPU(since, at time.Time, millis int64) {
	if u.cpuSince.IsZero() {
		u.cpuSince = since
	}
	u.cpuMeans = append(u.cpuMeans, cpuMean{at: at, millis: max(millis, 0)})
}

// sumTree adds up what the processes of a tree use. A process that is gone is
// left out; one that cannot be read makes that total unknown. written may be
// nil when the total comes from elsewhere (a job object).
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
