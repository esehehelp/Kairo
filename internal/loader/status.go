package loader

import (
	"context"
	"encoding/json"
	"os"
	"sync/atomic"
	"time"
)

type Status struct {
	At            time.Time      `json:"at"`
	World         int            `json:"world"`
	Ranks         []RankStatus   `json:"ranks,omitempty"`
	Error         string         `json:"error,omitempty"`
	WindowSeconds float64        `json:"window_seconds,omitempty"`
	Planned       int64          `json:"planned,omitempty"`
	Sources       []SourceStatus `json:"sources,omitempty"`
}

type RankStatus struct {
	Rank           int        `json:"rank"`
	Position       Position   `json:"position"`
	Taker          bool       `json:"taker"`
	Queued         int        `json:"queued"`
	QueueItems     int        `json:"queue_items"`
	QueuedBytes    int64      `json:"queued_bytes"`
	BudgetBytes    int64      `json:"budget_bytes"`
	Ended          bool       `json:"ended,omitempty"`
	Taken          int64      `json:"taken"`
	TakenBytes     int64      `json:"taken_bytes"`
	StarvedSeconds float64    `json:"starved_seconds"`
	Reading        []SourceAt `json:"reading,omitempty"`
	ItemsPerSecond float64    `json:"items_per_second"`
	BytesPerSecond float64    `json:"bytes_per_second"`
	StarvedShare   float64    `json:"starved_share"`
}

type SourceAt struct {
	Source string `json:"source"`
	Epoch  int64  `json:"epoch"`
	File   string `json:"file,omitempty"`
}

type rankCounters struct {
	taken, takenBytes, starved atomic.Int64
}

func (in *inputs) reading(prev []SourceAt) []SourceAt {
	changed := len(prev) != len(in.sources)
	for i, s := range in.sources {
		if changed || prev[i].Epoch != s.epoch || prev[i].File != s.fileName() {
			changed = true
			break
		}
	}
	if !changed {
		return nil
	}
	at := make([]SourceAt, len(in.sources))
	for i, s := range in.sources {
		at[i] = SourceAt{Source: s.spec.Name, Epoch: s.epoch, File: s.fileName()}
	}
	return at
}

func (s *sourceStream) fileName() string {
	if s.byUnits {
		return s.unitFileName()
	}
	if s.file < 0 || s.file >= len(s.order) {
		return ""
	}
	return s.spec.Files[s.order[s.file]].Name
}

func (l *Loader) Status() Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := Status{At: time.Now().UTC(), World: l.world, Planned: l.Spec.Planned, Sources: l.sourceStatus()}
	if l.hard != nil {
		st.Error = l.hard.Error()
	}
	gen := l.gen
	for r := 0; r < l.world; r++ {
		rs := RankStatus{Rank: r, Position: l.delivered[r], Taker: l.present[r], QueueItems: rankQueue}
		if r < len(l.counters) {
			c := &l.counters[r]
			rs.Taken, rs.TakenBytes = c.taken.Load(), c.takenBytes.Load()
			rs.StarvedSeconds = time.Duration(c.starved.Load()).Seconds()
		}
		if gen != nil {
			rs.Queued, rs.BudgetBytes = len(gen.queues[r]), gen.budget
			if gen.queuedBytes != nil {
				rs.QueuedBytes = gen.queuedBytes[r].Load()
			}
			if gen.reading != nil {
				if at := gen.reading[r].Load(); at != nil {
					rs.Reading = *at
				}
			}
			select {
			case <-gen.done[r]:
				rs.Ended = gen.last[r] != nil && gen.last[r].end
			default:
			}
		}
		st.Ranks = append(st.Ranks, rs)
	}
	return st
}

func (l *Loader) WriteStatus(ctx context.Context, path string, every, window time.Duration) {
	var history []Status
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		st := l.Status()
		history = recent(history, st, window)
		withRates(&st, history[0])
		l.keepDistinct()
		if body, err := json.Marshal(st); err == nil {
			tmp := path + ".tmp"
			if os.WriteFile(tmp, body, 0o644) == nil {
				_ = os.Rename(tmp, path)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func recent(history []Status, st Status, window time.Duration) []Status {
	if len(history) > 0 && history[len(history)-1].World != st.World {
		history = nil
	}
	history = append(history, st)
	for len(history) > 1 && st.At.Sub(history[0].At) > window {
		history = history[1:]
	}
	return history
}

func withRates(st *Status, before Status) {
	span := st.At.Sub(before.At).Seconds()
	if span <= 0 || before.World != st.World {
		return
	}
	st.WindowSeconds = span
	for i := range st.Ranks {
		now, then := &st.Ranks[i], before.Ranks[i]
		now.ItemsPerSecond = float64(now.Taken-then.Taken) / span
		now.BytesPerSecond = float64(now.TakenBytes-then.TakenBytes) / span
		now.StarvedShare = min(1, max(0, (now.StarvedSeconds-then.StarvedSeconds)/span))
	}
}
