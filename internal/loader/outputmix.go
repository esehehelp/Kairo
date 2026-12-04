package loader

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var outputChunk = 1024

const maxOutputWeight = 1_000_000

type mixState struct {
	Record  int64   `json:"record"`
	Taken   []int64 `json:"taken"`
	Prev    []int64 `json:"prev"`
	Outputs []int64 `json:"outputs"`
}

func newMixState(sources int) mixState {
	return mixState{Taken: make([]int64, sources), Prev: make([]int64, sources), Outputs: make([]int64, sources)}
}

func (st mixState) picks(weights []int64, n int) []int {
	var sum int64
	for _, w := range weights {
		sum += w
	}
	rate := make([]int64, len(weights))
	expected := make([]int64, len(weights))
	var total int64
	for s := range weights {
		rate[s] = 1000
		if st.Prev[s] > 0 {
			rate[s] = st.Outputs[s] * 1000 / st.Prev[s]
		}
		expected[s] = st.Outputs[s]*1000 + rate[s]*(st.Taken[s]-st.Prev[s])
		total += expected[s]
	}
	out := make([]int, n)
	for i := range out {
		best, bestBy := 0, int64(0)
		for s, w := range weights {
			if by := w*total - expected[s]*sum; s == 0 || by > bestBy {
				best, bestBy = s, by
			}
		}
		out[i] = best
		expected[best] += rate[best]
		total += rate[best]
	}
	return out
}

type rankSource struct {
	*sourceStream
	rank, world int64
	started     bool
}

func (rs *rankSource) seekTo(ctx context.Context, n int64) error {
	rs.started = false
	return rs.seek(ctx, n*rs.world+rs.rank)
}

func (rs *rankSource) nextOwn(ctx context.Context) ([]byte, int64, error) {
	if rs.started {
		for i := int64(1); i < rs.world; i++ {
			if _, _, err := rs.next(ctx); err != nil {
				return nil, 0, err
			}
		}
	}
	rec, epoch, err := rs.next(ctx)
	if err != nil {
		return nil, 0, err
	}
	rs.started = true
	return rec, epoch, nil
}

func (l *Loader) orderStateFile(r int) string {
	return filepath.Join(l.OrderState, fmt.Sprintf("rank-%d.jsonl", r))
}

func (l *Loader) keepMixState(r int, st mixState) error {
	if l.OrderState == "" {
		return nil
	}
	if err := os.MkdirAll(l.OrderState, 0o755); err != nil {
		return fmt.Errorf("the stream's order state: %w", err)
	}
	body, err := json.Marshal(st)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(l.orderStateFile(r), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return fmt.Errorf("the stream's order state: %w", err)
	}
	_, err = f.Write(append(body, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("the stream's order state: %w", err)
	}
	return nil
}

func (l *Loader) mixStateAt(r int, record int64, sources int) (mixState, error) {
	if record == 0 {
		return newMixState(sources), nil
	}
	if l.OrderState == "" {
		return mixState{}, fmt.Errorf("rank %d starts at its record %d of a stream weighted by output, and no order state is kept (the loader's --order-state)", r, record)
	}
	f, err := os.Open(l.orderStateFile(r))
	if err != nil {
		return mixState{}, fmt.Errorf("rank %d starts at its record %d of a stream weighted by output: its order state: %w", r, record, err)
	}
	defer f.Close()
	var best *mixState
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<16), 1<<24)
	for sc.Scan() {
		var st mixState
		if json.Unmarshal(sc.Bytes(), &st) != nil || len(st.Taken) != sources || len(st.Prev) != sources || len(st.Outputs) != sources {
			continue
		}
		if st.Record <= record && (best == nil || st.Record > best.Record) {
			best = &st
		}
	}
	if err := sc.Err(); err != nil {
		return mixState{}, fmt.Errorf("rank %d's order state: %w", r, err)
	}
	if best == nil {
		return mixState{}, fmt.Errorf("rank %d starts at its record %d of a stream weighted by output, and its order state has no chunk starting at or before it", r, record)
	}
	return *best, nil
}

type outputMeta struct {
	record int64
	source int
	chunk  int64
	hand   bool
}

type chunkGave struct {
	chunk   int64
	outputs []int64
}

func (l *Loader) produceRankByOutput(ctx context.Context, gen *generation, r int, positions []Position) error {
	world := int64(len(positions))
	pos := positions[r]
	n := len(l.Spec.Sources)
	weights := make([]int64, n)
	sources := make([]*rankSource, n)
	defer func() {
		for _, s := range sources {
			if s != nil {
				s.Close()
			}
		}
	}()
	for i, spec := range l.Spec.Sources {
		weights[i] = int64(max(spec.Weight, 1))
		s, err := newSourceStream(spec, i, l.Fetch, l.Spec.ShuffleFiles, l.Spec.Seed, l.Learned, l.Identified)
		if err != nil {
			return err
		}
		s.byUnits, s.plans = l.Spec.Order == UnitOrder, &l.plans
		s.endEpoch = l.Spec.endEpochOf(i)
		sources[i] = &rankSource{sourceStream: s, rank: int64(r), world: world}
	}
	start, err := l.mixStateAt(r, pos.Record, n)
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
	}()
	errs := make(chan error, len(l.Spec.Stages)+1)
	groups := make(chan group, 64)
	var out <-chan group = groups
	for _, st := range l.Spec.Stages {
		st.Workers = max(1, max(st.Workers, 1)/int(world))
		out = runStage(ctx, st, out, errs, l.Stderr)
	}
	metas := make(chan outputMeta, 4096)
	gave := make(chan chunkGave, 64)
	orderErr := make(chan error, 1)
	started = true
	go func() {
		defer close(orderDone)
		defer close(groups)
		orderErr <- l.chooseByOutput(ctx, gen, r, sources, weights, start, pos, groups, metas, gave)
	}()
	current, counts := int64(-1), make([]int64, n)
	for grp := range out {
		var m outputMeta
		select {
		case m = <-metas:
		case <-ctx.Done():
			return ctx.Err()
		}
		if m.chunk != current {
			if current >= 0 {
				select {
				case gave <- chunkGave{chunk: current, outputs: counts}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			current, counts = m.chunk, make([]int64, n)
		}
		counts[m.source] += int64(len(grp.recs))
		if !m.hand {
			continue
		}
		if m.source < len(l.sources) {
			l.sources[m.source].gave(grp.recs)
		}
		outs, sub := grp.recs, int64(0)
		if m.record == pos.Record && pos.Sub > 0 {
			sub = pos.Sub
			if sub >= int64(len(outs)) {
				return fmt.Errorf("rank %d stands at output %d of its record %d, which gives %d outputs now: not the stream it was", r, sub, m.record, len(outs))
			}
			outs = outs[sub:]
		}
		if len(grp.recs) == 0 {
			if err := l.put(ctx, gen, r, item{record: m.record, skip: true}); err != nil {
				return err
			}
			continue
		}
		for i, data := range outs {
			if err := l.put(ctx, gen, r, item{record: m.record, sub: sub + int64(i), last: i == len(outs)-1, data: data}); err != nil {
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
	return nil
}

func (l *Loader) chooseByOutput(ctx context.Context, gen *generation, r int, sources []*rankSource, weights []int64, start mixState, pos Position,
	groups chan<- group, metas chan<- outputMeta, gave <-chan chunkGave) error {
	first := start.Record / int64(outputChunk)
	infos := newInfoCache(&l.Spec)
	send := func(m outputMeta, rec []byte, epoch int64) error {
		select {
		case metas <- m:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case groups <- group{g: m.record, from: recordFrom{source: m.source, epoch: epoch}, info: infos.of(recordFrom{source: m.source, epoch: epoch}), recs: [][]byte{rec}}:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	waitGave := func(chunk int64) ([]int64, error) {
		select {
		case g := <-gave:
			if g.chunk != chunk {
				return nil, fmt.Errorf("rank %d: chunk %d's outputs counted where chunk %d's were due", r, g.chunk, chunk)
			}
			return g.outputs, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	var at []SourceAt
	status := func(s int) {
		if now := readingOf(sources, at); now != nil {
			at = now
			gen.reading[r].Store(&now)
		}
		if s < len(l.sources) {
			l.sources[s].reading(sources[s].read, sources[s].epoch)
		}
	}
	if first > 0 {
		for s, src := range sources {
			if err := src.seekTo(ctx, start.Prev[s]); err != nil {
				return err
			}
			for i := start.Prev[s]; i < start.Taken[s]; i++ {
				rec, epoch, err := src.nextOwn(ctx)
				if err != nil {
					return fmt.Errorf("rank %d: the chunk before its record %d: %w", r, start.Record, err)
				}
				status(s)
				if err := send(outputMeta{record: -1, source: s, chunk: first - 1}, rec, epoch); err != nil {
					return err
				}
			}
		}
	} else {
		for s, src := range sources {
			if err := src.seekTo(ctx, start.Taken[s]); err != nil {
				return err
			}
		}
	}
	st := start
	outputs := append([]int64(nil), start.Outputs...)
	for c := first; ; c++ {
		if c > first {
			if c >= 2 {
				g, err := waitGave(c - 2)
				if err != nil {
					return err
				}
				for s := range outputs {
					outputs[s] += g[s]
				}
			}
			st.Outputs = append([]int64(nil), outputs...)
		}
		if err := l.keepMixState(r, st); err != nil {
			return err
		}
		picks := st.picks(weights, outputChunk)
		recs, from, epochs := make([][]byte, 0, len(picks)), make([]int, 0, len(picks)), make([]int64, 0, len(picks))
		taken := append([]int64(nil), st.Taken...)
		ended := false
		for _, s := range picks {
			rec, epoch, err := sources[s].nextOwn(ctx)
			if errors.Is(err, errSourceEnded) {
				ended = true
				break
			}
			if err != nil {
				return err
			}
			status(s)
			recs, from, epochs = append(recs, rec), append(from, s), append(epochs, epoch)
			taken[s]++
		}
		var perm []int
		if l.Spec.Block > 1 && len(recs) > 1 {
			perm = permutation(len(recs), seedOf(l.Spec.Seed, "output-chunk", uint64(r), uint64(c)))
		}
		for t := range recs {
			i := t
			if perm != nil {
				i = perm[t]
			}
			k := st.Record + int64(t)
			if err := send(outputMeta{record: k, source: from[i], chunk: c, hand: k >= pos.Record}, recs[i], epochs[i]); err != nil {
				return err
			}
			recs[i] = nil
		}
		end := st.Record + int64(len(from))
		if ended {
			if pos.Record > end || pos.Record == end && pos.Sub > 0 {
				return fmt.Errorf("rank %d was to start at %+v, past the stream's end (its %d records)", r, pos, end)
			}
			return nil
		}
		st = mixState{Record: end, Taken: taken, Prev: st.Taken}
	}
}

func readingOf(sources []*rankSource, prev []SourceAt) []SourceAt {
	changed := len(prev) != len(sources)
	for i, s := range sources {
		if changed || prev[i].Epoch != s.epoch || prev[i].File != s.fileName() {
			changed = true
			break
		}
	}
	if !changed {
		return nil
	}
	at := make([]SourceAt, len(sources))
	for i, s := range sources {
		at[i] = SourceAt{Source: s.spec.Name, Epoch: s.epoch, File: s.fileName()}
	}
	return at
}
