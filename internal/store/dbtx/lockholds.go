package dbtx

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

type holderKey struct{}

func WithHolder(ctx context.Context, name string) context.Context {
	return context.WithValue(ctx, holderKey{}, name)
}

func Holder(ctx context.Context) string {
	if name, ok := ctx.Value(holderKey{}).(string); ok && name != "" {
		return name
	}
	return "(unnamed)"
}

type LockHold struct {
	Holder string        `json:"holder"`
	Count  int           `json:"count"`
	Total  time.Duration `json:"total"`
	Max    time.Duration `json:"max"`
}

type lockingKey struct{}

type held struct {
	holder string
	since  time.Time
	began  time.Time
}

type LockHolds struct {
	mu        sync.Mutex
	held      map[*pgx.Conn]held
	stats     map[string]*LockHold
	started   time.Time
	now       func() time.Time
	onSlow    func(SlowStatement)
	slowAfter time.Duration
}

type SlowStatement struct {
	Holder string
	SQL    string
	Took   time.Duration
	Error  string
}

const SlowStatementAfter = 2 * time.Second

const slowStatementShown = 300

type slowKey struct{}

type slowStart struct {
	at     time.Time
	sql    string
	holder string
}

func (h *LockHolds) SetOnSlow(f func(SlowStatement)) {
	h.mu.Lock()
	h.onSlow = f
	h.mu.Unlock()
}

func (h *LockHolds) SetSlowAfter(d time.Duration) {
	h.mu.Lock()
	h.slowAfter = d
	h.mu.Unlock()
}

func NewLockHolds() *LockHolds {
	return &LockHolds{held: map[*pgx.Conn]held{}, stats: map[string]*LockHold{}, started: time.Now(), now: time.Now, slowAfter: SlowStatementAfter}
}

func isLock(sql string) bool { return sql == LockStatement || sql == UnboundedLockStatement }

func (h *LockHolds) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	switch {
	case isLock(data.SQL):
		return context.WithValue(ctx, lockingKey{}, Holder(ctx))
	case strings.EqualFold(data.SQL, "commit") || strings.EqualFold(data.SQL, "rollback"):
		h.end(conn)
	default:
		h.mu.Lock()
		was, holding := h.held[conn]
		h.mu.Unlock()
		if holding {
			return context.WithValue(ctx, slowKey{}, slowStart{at: h.now(), sql: data.SQL, holder: was.holder})
		}
	}
	return ctx
}

func (h *LockHolds) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	if s, ok := ctx.Value(slowKey{}).(slowStart); ok {
		h.mu.Lock()
		f, after := h.onSlow, h.slowAfter
		h.mu.Unlock()
		if took := h.now().Sub(s.at); took >= after {
			if f != nil {
				sql := strings.Join(strings.Fields(s.sql), " ")
				if len(sql) > slowStatementShown {
					sql = sql[:slowStatementShown] + "…"
				}
				slow := SlowStatement{Holder: s.holder, SQL: sql, Took: took}
				if data.Err != nil {
					slow.Error = data.Err.Error()
				}
				f(slow)
			}
		}
		return
	}
	holder, ok := ctx.Value(lockingKey{}).(string)
	if !ok || data.Err != nil {
		return
	}
	h.mu.Lock()
	at := h.now()
	h.held[conn] = held{holder: holder, since: at, began: at}
	h.mu.Unlock()
}

func (h *LockHolds) end(conn *pgx.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	was, ok := h.held[conn]
	if !ok {
		return
	}
	delete(h.held, conn)
	s := h.stat(was.holder)
	s.Count++
	s.Total += h.now().Sub(was.since)
	s.Max = max(s.Max, h.now().Sub(was.began))
}

func (h *LockHolds) stat(holder string) *LockHold {
	s := h.stats[holder]
	if s == nil {
		s = &LockHold{Holder: holder}
		h.stats[holder] = s
	}
	return s
}

func (h *LockHolds) Take() ([]LockHold, time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	at := h.now()
	for conn, was := range h.held {
		s := h.stat(was.holder)
		s.Total += at.Sub(was.since)
		s.Max = max(s.Max, at.Sub(was.began))
		was.since = at
		h.held[conn] = was
	}
	out := make([]LockHold, 0, len(h.stats))
	for _, s := range h.stats {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Total > out[j].Total || out[i].Total == out[j].Total && out[i].Holder < out[j].Holder
	})
	window := at.Sub(h.started)
	h.stats, h.started = map[string]*LockHold{}, at
	return out, window
}

func (h *LockHolds) Holding(longer time.Duration) []LockHold {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []LockHold
	for _, was := range h.held {
		if took := h.now().Sub(was.began); took >= longer {
			out = append(out, LockHold{Holder: was.holder, Count: 1, Total: took, Max: took})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Total > out[j].Total })
	return out
}

type Tracers []pgx.QueryTracer

func (t Tracers) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	for _, tr := range t {
		ctx = tr.TraceQueryStart(ctx, conn, data)
	}
	return ctx
}

func (t Tracers) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	for _, tr := range t {
		tr.TraceQueryEnd(ctx, conn, data)
	}
}
