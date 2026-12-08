package loader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"
)

type Position struct {
	Rank   int   `json:"rank"`
	Record int64 `json:"record"`
	Sub    int64 `json:"sub"`
}

type item struct {
	record int64
	sub    int64
	last   bool
	skip   bool
	data   []byte
	end    bool
	err    error
}

const rankQueue = 4096

type Loader struct {
	Spec       Spec
	Fetch      *Fetcher
	Stderr     io.Writer
	Learned    func(source int, f File, records int64)
	Identified func(source int, f File)
	StateDir   string
	OrderState string
	UnitsDir   string

	mu        sync.Mutex
	world     int
	delivered []Position
	floor     []Position
	present   []bool
	served    []bool
	gen       *generation
	done      []chan struct{}
	stopped   bool
	hard      error
	counters  []rankCounters
	plans     unitPlans
	sources   []sourceCounters

	outputs, bytes atomic.Int64
}

type generation struct {
	cancel      context.CancelFunc
	ctx         context.Context
	queues      []chan item
	budgets     []*semaphore.Weighted
	budget      int64
	queuedBytes []atomic.Int64
	reading     []atomic.Pointer[[]SourceAt]
	done        []chan struct{}
	last        []*item
}

func (l *Loader) Start(ctx context.Context, world int, positions []Position) error {
	if err := l.Spec.check(); err != nil {
		return err
	}
	if world < 1 {
		return fmt.Errorf("a stream is for 1 or more ranks, not %d", world)
	}
	if l.Stderr == nil {
		l.Stderr = os.Stderr
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(positions) > 0 && len(positions) != world {
		return fmt.Errorf("positions of %d ranks, for %d ranks (a run keeps its ranks)", len(positions), world)
	}
	l.world = world
	l.present, l.served = make([]bool, world), make([]bool, world)
	l.counters = make([]rankCounters, world)
	if l.StateDir != "" {
		if kept := l.keptWorldLocked(); kept != 0 && kept != world {
			return fmt.Errorf("the stream was started for %d ranks, not %d (a run keeps its ranks)", kept, world)
		}
		if err := os.WriteFile(filepath.Join(l.StateDir, "world"), []byte(strconv.Itoa(world)), 0o644); err != nil {
			return fmt.Errorf("the stream's state: %w", err)
		}
		for r := range l.served {
			_, err := os.Stat(filepath.Join(l.StateDir, fmt.Sprintf("served-%d", r)))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("the stream's state: %w", err)
			}
			l.served[r] = err == nil
		}
	}
	l.delivered = make([]Position, world)
	seen := make([]bool, world)
	for r := range l.delivered {
		l.delivered[r] = Position{Rank: r}
	}
	for _, p := range positions {
		if p.Rank < 0 || p.Rank >= world || seen[p.Rank] || p.Record < 0 || p.Record > maxRecord || p.Sub < 0 || p.Sub > maxSub {
			return fmt.Errorf("positions %v are not one each of ranks 0..%d", positions, world-1)
		}
		seen[p.Rank] = true
		l.delivered[p.Rank] = p
	}
	l.floor = append([]Position(nil), l.delivered...)
	if l.OrderState != "" {
		l.plans.countsAt = filepath.Join(l.OrderState, unitCountsFile)
	}
	if len(l.sources) != len(l.Spec.Sources) {
		l.sources = newSourceCounters(len(l.Spec.Sources))
		l.loadDistinct()
	}
	l.plans.buildDir = l.UnitsDir
	if l.plans.buildDir == "" && l.StateDir != "" {
		l.plans.buildDir = filepath.Join(l.StateDir, "units")
	}
	l.startLocked(ctx)
	return nil
}

func (l *Loader) Stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopped = true
	if l.gen != nil {
		l.gen.cancel()
	}
	l.plans.removeMade()
}

func (l *Loader) World() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.world
}

func (l *Loader) Delivered() []Position {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Position(nil), l.delivered...)
}

func (l *Loader) startLocked(parent context.Context) {
	if l.gen != nil {
		l.gen.cancel()
	}
	if l.hard != nil {
		gen := &generation{cancel: func() {}, queues: make([]chan item, l.world), done: make([]chan struct{}, l.world), last: make([]*item, l.world)}
		for r := range gen.queues {
			gen.queues[r], gen.done[r], gen.last[r] = make(chan item), make(chan struct{}), &item{err: l.hard}
			close(gen.done[r])
		}
		l.gen = gen
		return
	}
	ctx, cancel := context.WithCancel(parent)
	gen := &generation{cancel: cancel, ctx: ctx, queues: make([]chan item, l.world), done: make([]chan struct{}, l.world), last: make([]*item, l.world), budget: l.rankBudget(),
		queuedBytes: make([]atomic.Int64, l.world), reading: make([]atomic.Pointer[[]SourceAt], l.world)}
	for r := range gen.queues {
		gen.queues[r], gen.done[r] = make(chan item, rankQueue), make(chan struct{})
		gen.budgets = append(gen.budgets, semaphore.NewWeighted(gen.budget))
	}
	kept := l.done[:0]
	for _, d := range l.done {
		select {
		case <-d:
		default:
			kept = append(kept, d)
		}
	}
	l.done = append(kept, gen.done...)
	l.gen = gen
	positions := append([]Position(nil), l.delivered...)
	for r := range positions {
		go func() {
			defer close(gen.done[r])
			err := l.produceRank(ctx, gen, r, positions)
			if ctx.Err() != nil {
				return
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			if err == nil {
				gen.last[r] = &item{end: true}
				return
			}
			l.hard = err
			for q := range gen.last {
				gen.last[q] = &item{err: err}
			}
			cancel()
		}()
	}
}

func (l *Loader) produceRank(ctx context.Context, gen *generation, r int, positions []Position) error {
	if l.Spec.WeightBy == WeightByOutput {
		return l.produceRankByOutput(ctx, gen, r, positions)
	}
	world := int64(len(positions))
	pos := positions[r]
	in, err := newInputs(l.Spec, l.Fetch, &l.plans, l.Learned, l.Identified)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	orderDone := make(chan struct{})
	started := false
	defer func() {
		cancel()
		if started {
			<-orderDone
		}
		in.Close()
	}()
	order := newOrderer(in, l.Spec.Block, l.Spec.Seed)
	if world > 1 {
		order.keep = func(g int64) bool { return int(g%world) == r }
	}
	if err := order.seek(ctx, pos.Record*world+int64(r), world-1); err != nil {
		return err
	}
	errs := make(chan error, len(l.Spec.Stages)+1)
	groups := make(chan group, 64)
	var out <-chan group = groups
	for _, st := range l.Spec.Stages {
		st.Workers = max(1, max(st.Workers, 1)/int(world))
		out = runStage(ctx, st, out, errs, l.Stderr)
	}
	orderErr := make(chan error, 1)
	started = true
	go func() {
		defer close(orderDone)
		defer close(groups)
		var at []SourceAt
		infos := newInfoCache(&l.Spec)
		for {
			g, rec, from, ok, err := order.next(ctx)
			if err != nil || !ok {
				orderErr <- err
				return
			}
			if now := in.reading(at); now != nil {
				at = now
				gen.reading[r].Store(&now)
			}
			if src := in.sources[from.source]; from.source < len(l.sources) {
				l.sources[from.source].reading(src.read, src.epoch)
			}
			if int(g%world) != r || g/world < pos.Record {
				continue
			}
			select {
			case groups <- group{g: g, from: from, info: infos.of(from), recs: [][]byte{rec}}:
			case <-ctx.Done():
				orderErr <- ctx.Err()
				return
			}
		}
	}()
	for grp := range out {
		k := grp.g / world
		outs, sub := grp.recs, int64(0)
		if k == pos.Record && pos.Sub > 0 {
			sub = pos.Sub
			if sub >= int64(len(outs)) {
				return fmt.Errorf("rank %d stands at output %d of its record %d, which gives %d outputs now: not the stream it was", r, sub, k, len(outs))
			}
			outs = outs[sub:]
		}
		if grp.from.source < len(l.sources) {
			l.sources[grp.from.source].gave(grp.recs)
		}
		if len(grp.recs) == 0 {
			if err := l.put(ctx, gen, r, item{record: k, skip: true}); err != nil {
				return err
			}
			continue
		}
		for i, data := range outs {
			it := item{record: k, sub: sub + int64(i), last: i == len(outs)-1, data: data}
			if err := l.put(ctx, gen, r, it); err != nil {
				return err
			}
			l.outputs.Add(1)
			l.bytes.Add(int64(len(data)))
		}
	}
	select {
	case err := <-errs:
		return err
	default:
	}
	if err := <-orderErr; err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	total, records := order.g, int64(0)
	if total > int64(r) {
		records = (total - int64(r) + world - 1) / world
	}
	if pos.Record > records || pos.Record == records && pos.Sub > 0 {
		return fmt.Errorf("rank %d was to start at %+v, past the stream's end (its %d records)", r, pos, records)
	}
	return nil
}

func (l *Loader) put(ctx context.Context, gen *generation, r int, it item) error {
	cost := gen.cost(it)
	if err := gen.budgets[r].Acquire(ctx, cost); err != nil {
		return err
	}
	gen.queuedBytes[r].Add(cost)
	select {
	case gen.queues[r] <- it:
		return nil
	case <-ctx.Done():
		gen.budgets[r].Release(cost)
		gen.queuedBytes[r].Add(-cost)
		return ctx.Err()
	}
}

func (l *Loader) attach(_ context.Context, r int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.present[r] = true
}

func (l *Loader) detach(r int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.present[r] = false
}

func (l *Loader) keptWorld() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.keptWorldLocked()
}

func (l *Loader) keptWorldLocked() int {
	if l.StateDir == "" {
		return 0
	}
	body, err := os.ReadFile(filepath.Join(l.StateDir, "world"))
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(body)))
	return n
}

func (l *Loader) servedBefore(r int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.served[r]
}

func (gen *generation) cost(it item) int64 {
	return min(int64(len(it.data))+64, gen.budget)
}

func (l *Loader) rankBudget() int64 {
	if l.Spec.MemoryBytes <= 0 {
		return 64 << 20
	}
	return max(l.Spec.MemoryBytes/4/int64(l.world), 1<<20)
}

var ErrRankTaken = errors.New("rank taken")

func (l *Loader) take(r int, wait time.Duration) (item, bool) {
	l.mu.Lock()
	gen, counters := l.gen, l.counters
	l.mu.Unlock()
	if gen == nil {
		return item{}, false
	}
	select {
	case it := <-gen.queues[r]:
		return l.took(gen, r, it)
	default:
	}
	if r < len(counters) {
		defer func(start time.Time) { counters[r].starved.Add(int64(time.Since(start))) }(time.Now())
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case it := <-gen.queues[r]:
		return l.took(gen, r, it)
	case <-gen.done[r]:
		select {
		case it := <-gen.queues[r]:
			return l.took(gen, r, it)
		default:
		}
		l.mu.Lock()
		last, current := gen.last[r], l.gen == gen
		l.mu.Unlock()
		if last == nil || !current {
			return item{}, false
		}
		return *last, true
	case <-timer.C:
		return item{}, false
	}
}

func (l *Loader) took(gen *generation, r int, it item) (item, bool) {
	if gen.budgets != nil && !it.end && it.err == nil {
		gen.budgets[r].Release(gen.cost(it))
		gen.queuedBytes[r].Add(-gen.cost(it))
	}
	l.mu.Lock()
	current := l.gen == gen
	if current && !it.end && it.err == nil && !it.skip && r < len(l.counters) {
		l.counters[r].taken.Add(1)
		l.counters[r].takenBytes.Add(int64(len(it.data)))
	}
	if current && !it.end && it.err == nil && !l.served[r] {
		l.served[r] = true
		if l.StateDir != "" {
			f, err := os.Create(filepath.Join(l.StateDir, fmt.Sprintf("served-%d", r)))
			if err == nil {
				err = f.Close()
			}
			if err != nil {
				l.hard = fmt.Errorf("the stream's state: %w", err)
				l.startLocked(context.Background())
				l.mu.Unlock()
				return item{}, false
			}
		}
	}
	if current && !it.end && it.err == nil {
		switch {
		case it.skip || it.last:
			l.delivered[r] = Position{Rank: r, Record: it.record + 1}
		default:
			l.delivered[r] = Position{Rank: r, Record: it.record, Sub: it.sub + 1}
		}
	}
	l.mu.Unlock()
	if !current {
		return item{}, false
	}
	return it, true
}

func (l *Loader) resume(ctx context.Context, r int, p Position) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.floor[r]; p.Record < f.Record || p.Record == f.Record && p.Sub < f.Sub {
		return fmt.Errorf("rank %d comes back at %+v, before where its stream started (%+v)", r, p, f)
	}
	if l.delivered[r] == p || l.stopped {
		return nil
	}
	l.delivered[r] = p
	l.startLocked(ctx)
	return nil
}
