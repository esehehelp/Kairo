package bench

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

type RefusedError struct{ Reason string }

func (e *RefusedError) Error() string { return "refused: " + e.Reason }

func refuse(format string, args ...any) error {
	return &RefusedError{Reason: fmt.Sprintf(format, args...)}
}

type limitError struct{ limit, detail string }

func (e *limitError) Error() string { return e.limit + ": " + e.detail }

type plan struct {
	version int
	units   []string
	params  map[string]any
	device  map[string]any
	setup   map[string]any
	work    func(ctx context.Context, m *meter) error
	check   func() error
	finish  func(end *endRecord)
}

type meter struct {
	units []string
	work  []atomic.Uint64
	ops   atomic.Uint64

	mu        sync.Mutex
	recorders []*latencyRecorder
}

func newMeter(units []string) *meter {
	return &meter{units: units, work: make([]atomic.Uint64, len(units))}
}

func (m *meter) add(ops uint64, n ...uint64) {
	for i, v := range n {
		m.work[i].Add(v)
	}
	m.ops.Add(ops)
}

type latencyRecorder struct {
	mu sync.Mutex
	h  histogram
}

func (m *meter) recorder() *latencyRecorder {
	r := &latencyRecorder{}
	m.mu.Lock()
	m.recorders = append(m.recorders, r)
	m.mu.Unlock()
	return r
}

func (r *latencyRecorder) record(began int64) {
	d := max(monoNow()-began, 0)
	r.mu.Lock()
	r.h.record(uint64(d))
	r.mu.Unlock()
}

func (m *meter) take(into *histogram) (map[string]uint64, uint64) {
	work := make(map[string]uint64, len(m.units))
	for i, u := range m.units {
		work[u] = m.work[i].Swap(0)
	}
	ops := m.ops.Swap(0)
	m.mu.Lock()
	recorders := m.recorders
	m.mu.Unlock()
	for _, r := range recorders {
		r.mu.Lock()
		into.merge(&r.h)
		r.h.reset()
		r.mu.Unlock()
	}
	return work, ops
}

type prepareFunc func(ctx context.Context, cfg *Config, p *plan) error

var preparers = map[string]prepareFunc{
	"cpu-compute":    prepareCompute,
	"cpu-single":     prepareCompute,
	"cpu-stream":     prepareStream,
	"disk-seq":       prepareStorage,
	"disk-rand":      prepareStorage,
	"disk-fsync":     prepareStorage,
	"disk-sustained": prepareStorage,
	"net-latency":    prepareNetLatency,
	"net-bandwidth":  prepareNetBandwidth,
}

func Run(ctx context.Context, out io.Writer, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	em := newEmitter(out, cfg.Workload)
	p := &plan{version: 1, params: baseParams(&cfg), device: map[string]any{}, setup: map[string]any{}, finish: func(*endRecord) {}}
	err := preparers[cfg.Workload](ctx, &cfg, p)
	if err != nil {
		end := &endRecord{Params: p.params, Device: p.device, Work: map[string]uint64{}}
		if len(p.device) == 0 {
			end.Device = nil
		}
		p.finish(end)
		if ctx.Err() != nil {
			end.Reason = "signal"
			em.write(finish(em, end, now()))
			return nil
		}
		return fail(em, end, err)
	}
	return runPlan(ctx, em, &cfg, p)
}

func fail(em *emitter, end *endRecord, err error) error {
	end.Reason = "error"
	if errors.As(err, new(*RefusedError)) {
		end.Reason = "refused"
	}
	msg := err.Error()
	end.Error = &msg
	em.write(finish(em, end, now()))
	return err
}

func finish(em *emitter, end *endRecord, at instant) *endRecord {
	end.header = em.header("end", at)
	return end
}

func baseParams(cfg *Config) map[string]any {
	return map[string]any{"seconds": cfg.Seconds, "interval_ms": cfg.interval().Milliseconds()}
}

func runPlan(ctx context.Context, em *emitter, cfg *Config, p *plan) error {
	m := newMeter(p.units)
	start := now()
	em.started, em.origin = true, start.mono
	em.write(&startRecord{header: em.header("start", start), Version: p.version, Build: build(), Params: p.params,
		Units: p.units, Host: currentHost(), Device: p.device, Setup: p.setup})

	workCtx, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	workDone := make(chan error, 1)
	go func() { workDone <- p.work(workCtx, m) }()

	total := &histogram{}
	totalWork := make(map[string]uint64, len(p.units))
	var totalOps uint64
	index := 0
	begin := start
	emit := func(at instant) {
		var h histogram
		work, ops := m.take(&h)
		em.write(&intervalRecord{header: em.header("interval", at), Index: index, BeginNS: em.since(begin),
			EndNS: em.since(at), Work: work, Ops: ops, Latency: h.summary()})
		for u, v := range work {
			totalWork[u] += v
		}
		totalOps += ops
		total.merge(&h)
		index++
		begin = at
	}

	end := &endRecord{}
	var workErr error
	workEnded := false
	interval := cfg.interval()
	deadline, timed := start.mono+int64(cfg.duration()), cfg.duration() > 0
	untilNext := func() time.Duration {
		b := start.mono + int64(index+1)*int64(interval)
		if timed && deadline <= b {
			b = deadline
		}
		return time.Duration(b - monoNow())
	}
	timer := time.NewTimer(untilNext())
	defer timer.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			end.Reason = "signal"
			break loop
		case workErr = <-workDone:
			workEnded = true
			break loop
		case <-timer.C:
			at := now()
			if timed && at.mono >= deadline-int64(time.Millisecond) {
				end.Reason = "duration"
				break loop
			}
			emit(at)
			if p.check != nil {
				if err := p.check(); err != nil {
					workErr = err
					break loop
				}
			}
			timer.Reset(untilNext())
		}
	}
	stopWork()
	if !workEnded {
		if err := <-workDone; workErr == nil {
			workErr = err
		}
	}
	emit(now())
	end.ElapsedNS = em.since(begin)
	end.Intervals, end.Work, end.Ops, end.Latency = index, totalWork, totalOps, total.summary()
	p.finish(end)
	var limit *limitError
	switch {
	case errors.As(workErr, &limit):
		end.Reason, end.Limit, end.LimitDetail = "limit", limit.limit, limit.detail
	case workErr != nil:
		return fail(em, end, workErr)
	case end.Reason == "":
		end.Reason = "duration"
	}
	em.write(finish(em, end, now()))
	return nil
}
