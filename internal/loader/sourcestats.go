package loader

import (
	"container/heap"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/zeebo/xxh3"
)

const distinctK = 1024

const distinctFile = "distinct.json"

type SourceStatus struct {
	Source        string  `json:"source"`
	Epoch         int64   `json:"epoch"`
	Read          int64   `json:"read"`
	EpochRecords  int64   `json:"epoch_records,omitempty"`
	Given         int64   `json:"given"`
	Outputs       int64   `json:"outputs"`
	Distinct      int64   `json:"distinct,omitempty"`
	PlannedEpochs float64 `json:"planned_epochs,omitempty"`
}

func (s SourceStatus) Yield() float64 {
	if s.Given == 0 {
		return 1
	}
	return float64(s.Outputs) / float64(s.Given)
}

func (s SourceStatus) EpochsRead() float64 {
	if s.EpochRecords <= 0 {
		return float64(s.Epoch)
	}
	return float64(s.Read) / float64(s.EpochRecords)
}

func (s SourceStatus) TimesGiven() float64 {
	if s.Distinct <= 0 {
		return 0
	}
	return float64(s.Read) * s.Yield() / float64(s.Distinct)
}

type sourceCounters struct {
	read, epoch    atomic.Int64
	given, outputs atomic.Int64
	distinct       *kmv
}

func newSourceCounters(n int) []sourceCounters {
	out := make([]sourceCounters, n)
	for i := range out {
		out[i].distinct = newKMV(distinctK)
	}
	return out
}

func (c *sourceCounters) reading(read, epoch int64) {
	storeMax(&c.read, read)
	storeMax(&c.epoch, epoch)
}

func storeMax(v *atomic.Int64, n int64) {
	for {
		was := v.Load()
		if n <= was || v.CompareAndSwap(was, n) {
			return
		}
	}
}

func (c *sourceCounters) gave(outs [][]byte) {
	c.given.Add(1)
	c.outputs.Add(int64(len(outs)))
	if len(outs) == 0 {
		return
	}
	hashes := make([]uint64, len(outs))
	for i, o := range outs {
		hashes[i] = xxh3.Hash(o)
	}
	c.distinct.add(hashes...)
}

type kmv struct {
	mu      sync.Mutex
	k       int
	h       maxHeap
	set     map[uint64]struct{}
	changed bool
}

type maxHeap []uint64

func (h maxHeap) Len() int           { return len(h) }
func (h maxHeap) Less(i, j int) bool { return h[i] > h[j] }
func (h maxHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *maxHeap) Push(x any)        { *h = append(*h, x.(uint64)) }
func (h *maxHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func newKMV(k int) *kmv { return &kmv{k: k, set: map[uint64]struct{}{}} }

func (m *kmv) add(hashes ...uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, x := range hashes {
		if len(m.h) == m.k && x >= m.h[0] {
			continue
		}
		if _, ok := m.set[x]; ok {
			continue
		}
		heap.Push(&m.h, x)
		m.set[x] = struct{}{}
		if len(m.h) > m.k {
			delete(m.set, heap.Pop(&m.h).(uint64))
		}
		m.changed = true
	}
}

func (m *kmv) estimate() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.h) < m.k {
		return int64(len(m.h))
	}
	return int64(math.Round(float64(m.k-1) / (float64(m.h[0]) / math.Exp2(64))))
}

func (m *kmv) values() ([]uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := m.changed
	m.changed = false
	return append([]uint64(nil), m.h...), changed
}

func (l *Loader) loadDistinct() {
	if l.OrderState == "" {
		return
	}
	body, err := os.ReadFile(filepath.Join(l.OrderState, distinctFile))
	if err != nil {
		return
	}
	var kept map[string][]uint64
	if json.Unmarshal(body, &kept) != nil {
		return
	}
	for i, src := range l.Spec.Sources {
		l.sources[i].distinct.add(kept[src.Name]...)
	}
}

func (l *Loader) keepDistinct() {
	if l.OrderState == "" || l.sources == nil {
		return
	}
	kept := map[string][]uint64{}
	changed := false
	for i, src := range l.Spec.Sources {
		v, c := l.sources[i].distinct.values()
		kept[src.Name], changed = v, changed || c
	}
	if !changed {
		return
	}
	body, err := json.Marshal(kept)
	if err != nil {
		return
	}
	if os.MkdirAll(l.OrderState, 0o755) != nil {
		return
	}
	tmp := filepath.Join(l.OrderState, distinctFile+".new")
	if os.WriteFile(tmp, body, 0o644) == nil {
		_ = os.Rename(tmp, filepath.Join(l.OrderState, distinctFile))
	}
}

func (l *Loader) epochRecords(i int) (int64, bool) {
	if l.Spec.Order == UnitOrder {
		if p := l.plans.get(i); p != nil {
			if n, ok := p.perEpoch(); ok {
				return n, true
			}
		}
	}
	src := l.Spec.Sources[i]
	var total int64
	for _, f := range src.Files {
		if !f.Identified() {
			return 0, false
		}
		key, err := RecordsKey(f.SHA256, src.Format, src.Field, f.Name)
		n, ok := src.Records[key]
		if err != nil || !ok {
			return 0, false
		}
		total += n
	}
	return total, true
}

func (l *Loader) sourceStatus() []SourceStatus {
	if len(l.sources) != len(l.Spec.Sources) {
		return nil
	}
	out := make([]SourceStatus, len(l.sources))
	var given, outputs int64
	var weights float64
	for i := range l.sources {
		c := &l.sources[i]
		st := SourceStatus{Source: l.Spec.Sources[i].Name, Read: c.read.Load(), Epoch: c.epoch.Load(), Given: c.given.Load(), Outputs: c.outputs.Load(), Distinct: c.distinct.estimate()}
		if n, ok := l.epochRecords(i); ok {
			st.EpochRecords = n
		}
		given, outputs = given+st.Given, outputs+st.Outputs
		weights += float64(max(l.Spec.Sources[i].Weight, 1))
		out[i] = st
	}
	if l.Spec.Planned <= 0 {
		return out
	}
	yield := 1.0
	if given > 0 && outputs > 0 {
		yield = float64(outputs) / float64(given)
	}
	inputs := float64(l.Spec.Planned) / yield
	for i := range out {
		share := float64(max(l.Spec.Sources[i].Weight, 1)) / weights
		if given > 0 {
			share = float64(out[i].Given) / float64(given)
		}
		if out[i].EpochRecords > 0 {
			out[i].PlannedEpochs = inputs * share / float64(out[i].EpochRecords)
		}
	}
	return out
}
