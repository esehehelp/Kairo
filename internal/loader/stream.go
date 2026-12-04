package loader

import (
	"context"
	"errors"
	"fmt"
)

type Spec struct {
	Sources      []SourceSpec `json:"sources"`
	Seed         uint64       `json:"seed"`
	Block        int          `json:"block,omitempty"`
	ShuffleFiles bool         `json:"shuffle_files,omitempty"`
	Epochs       int64        `json:"epochs"`
	Stages       []Stage      `json:"stages,omitempty"`
	MemoryBytes  int64        `json:"memory_bytes,omitempty"`
	WeightBy     string       `json:"weight_by,omitempty"`
	Order        int          `json:"order,omitempty"`
	Planned      int64        `json:"planned,omitempty"`
}

const WeightByOutput = "output"

const maxBlock = 1 << 24

func (s Spec) check() error {
	if len(s.Sources) == 0 {
		return fmt.Errorf("a stream has at least one source")
	}
	if s.Block < 0 || s.Block > maxBlock {
		return fmt.Errorf("block %d: from 0 to %d records", s.Block, maxBlock)
	}
	if s.Epochs < 0 {
		return fmt.Errorf("epochs %d: 0 (no end) or more", s.Epochs)
	}
	if s.Planned < 0 {
		return fmt.Errorf("planned %d records: 0 (none planned) or more", s.Planned)
	}
	if s.Order < 0 || s.Order > LatestOrder {
		return fmt.Errorf("order %d: %d (files in turn) or %d (each source in a random order of its parts)", s.Order, FileOrder, UnitOrder)
	}
	for _, src := range s.Sources {
		if src.Epochs < 0 {
			return fmt.Errorf("source %s: epochs %d: 0 (no end of its own) or more", src.Name, src.Epochs)
		}
	}
	switch s.WeightBy {
	case "", "input":
	case WeightByOutput:
		for _, src := range s.Sources {
			if src.Weight < 0 || src.Weight > maxOutputWeight {
				return fmt.Errorf("source %s: weight %d (1 to %d)", src.Name, src.Weight, maxOutputWeight)
			}
		}
	default:
		return fmt.Errorf("weight_by %q: input or output", s.WeightBy)
	}
	for _, src := range s.Sources {
		for _, f := range src.Files {
			if why := f.AsPublished(); f.Identified() && why != "" {
				return fmt.Errorf("%w: %s", ErrChanged, why)
			}
		}
	}
	for i, st := range s.Stages {
		if len(st.Argv) == 0 {
			return fmt.Errorf("stage %d has no argv", i)
		}
		if st.Workers < 0 || st.Workers > 256 {
			return fmt.Errorf("stage %d: from 1 to 256 workers", i)
		}
	}
	return nil
}

type inputs struct {
	mix     *mixer
	sources []*sourceStream
	epochs  int64
	n       int64
	ended   bool
}

func newInputs(spec Spec, fetch *Fetcher, plans *unitPlans, learned func(int, File, int64), identified func(int, File)) (*inputs, error) {
	weights := make([]int, len(spec.Sources))
	in := &inputs{epochs: spec.Epochs}
	for i, src := range spec.Sources {
		weights[i] = src.Weight
		if weights[i] == 0 && len(spec.Sources) == 1 {
			weights[i] = 1
		}
		s, err := newSourceStream(src, i, fetch, spec.ShuffleFiles, spec.Seed, learned, identified)
		if err != nil {
			in.Close()
			return nil, err
		}
		s.byUnits, s.plans = spec.Order == UnitOrder, plans
		in.sources = append(in.sources, s)
	}
	mix, err := newMixer(weights)
	if err != nil {
		in.Close()
		return nil, err
	}
	in.mix = mix
	for i, s := range in.sources {
		s.endEpoch = spec.endEpochOf(i)
	}
	return in, nil
}

func (s Spec) endEpochOf(i int) int64 {
	end := s.Sources[i].Epochs
	if i == 0 && s.Epochs > 0 && (end == 0 || s.Epochs < end) {
		end = s.Epochs
	}
	return end
}

func (in *inputs) Close() {
	for _, s := range in.sources {
		s.Close()
	}
}

func (in *inputs) seek(ctx context.Context, n int64) error {
	in.n, in.ended = n, false
	for s, count := range in.mix.before(n) {
		if err := in.sources[s].seek(ctx, count); err != nil {
			return err
		}
	}
	return nil
}

func (in *inputs) next(ctx context.Context) ([]byte, recordFrom, bool, error) {
	if in.ended {
		return nil, recordFrom{}, false, nil
	}
	s := in.mix.source(in.n)
	rec, epoch, err := in.sources[s].next(ctx)
	if errors.Is(err, errSourceEnded) {
		in.ended = true
		return nil, recordFrom{}, false, nil
	}
	if err != nil {
		return nil, recordFrom{}, false, err
	}
	in.n++
	return rec, recordFrom{source: s, epoch: epoch}, true, nil
}

type orderer struct {
	in    *inputs
	block int64
	seed  uint64
	j     int64
	recs  [][]byte
	from  []recordFrom
	perm  []int
	t     int
	g     int64
	ended bool
	keep  func(g int64) bool
}

func newOrderer(in *inputs, block int, seed uint64) *orderer {
	if block < 1 {
		block = 1
	}
	return &orderer{in: in, block: int64(block), seed: seed, j: -1}
}

func (o *orderer) seek(ctx context.Context, g, slack int64) error {
	o.j, o.recs, o.perm, o.ended = g/o.block, nil, nil, false
	if err := o.in.seek(ctx, o.j*o.block); err != nil {
		return err
	}
	if err := o.fill(ctx); err != nil {
		return err
	}
	o.t, o.g = int(g%o.block), g
	if o.t > len(o.recs) {
		end := o.j*o.block + int64(len(o.recs))
		if g-end > slack {
			return fmt.Errorf("output %d is past the stream's end (%d)", g, end)
		}
		o.ended = true
	}
	return nil
}

func (o *orderer) fill(ctx context.Context) error {
	want := o.wanted(int(o.block))
	if err := o.read(ctx, int(o.block), want); err != nil {
		return err
	}
	if want != nil && len(o.recs) > 0 && int64(len(o.recs)) < o.block {
		n := len(o.recs)
		if err := o.in.seek(ctx, o.j*o.block); err != nil {
			return err
		}
		if err := o.read(ctx, n, o.wanted(n)); err != nil {
			return err
		}
		if len(o.recs) != n {
			return fmt.Errorf("block %d gave %d records, then %d", o.j, n, len(o.recs))
		}
	}
	if o.block > 1 {
		o.perm = permutation(len(o.recs), seedOf(o.seed, "block", uint64(o.j)))
	} else {
		o.perm = nil
	}
	o.t = 0
	return nil
}

func (o *orderer) read(ctx context.Context, n int, want []bool) error {
	o.recs, o.from = o.recs[:0], o.from[:0]
	for len(o.recs) < n {
		rec, from, ok, err := o.in.next(ctx)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if want != nil && !want[len(o.recs)] {
			rec = nil
		}
		o.recs, o.from = append(o.recs, rec), append(o.from, from)
	}
	return nil
}

func (o *orderer) wanted(n int) []bool {
	if o.keep == nil || o.block <= 1 {
		return nil
	}
	perm := permutation(n, seedOf(o.seed, "block", uint64(o.j)))
	want := make([]bool, n)
	for t, i := range perm {
		if o.keep(o.j*o.block + int64(t)) {
			want[i] = true
		}
	}
	return want
}

func (o *orderer) next(ctx context.Context) (int64, []byte, recordFrom, bool, error) {
	if o.ended {
		return 0, nil, recordFrom{}, false, nil
	}
	if o.t >= len(o.recs) {
		if o.recs != nil && int64(len(o.recs)) < o.block {
			o.ended = true
			return 0, nil, recordFrom{}, false, nil
		}
		o.j++
		if err := o.fill(ctx); err != nil {
			return 0, nil, recordFrom{}, false, err
		}
		if len(o.recs) == 0 {
			o.ended = true
			return 0, nil, recordFrom{}, false, nil
		}
	}
	i := o.t
	if o.perm != nil {
		i = o.perm[o.t]
	}
	rec, from := o.recs[i], o.from[i]
	o.recs[i] = nil
	g := o.g
	o.t++
	o.g++
	return g, rec, from, true, nil
}
