package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	runHistoryDepth   = 5
	runHistoryMaxAge  = 10 * time.Minute
	overrunFloor      = time.Minute
	suspendSettle     = 2 * time.Minute
	ramHistoryMin     = 1
	ramHeadroom       = 512 << 20
	ramUnknownLeast   = 1 << 30
	oomRestartsInARow = 5

	progressWindow  = time.Hour
	progressMinSpan = 10 * time.Minute
	progressFresh   = 2 * ProgressIdleInterval
)

type runHistory struct {
	runs map[string][]float64
	ram  map[string][]int64
}

type runHistoryCache struct {
	mu      sync.Mutex
	history *runHistory
	loaded  time.Time
	stale   atomic.Bool
}

func (c *runHistoryCache) invalidate() { c.stale.Store(true) }

func (s *Store) runHistory(ctx context.Context) *runHistory {
	c := &s.runs
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.history != nil && !c.stale.Load() && time.Since(c.loaded) < runHistoryMaxAge {
		return c.history
	}
	c.stale.Store(false)
	h, err := loadRunHistory(ctx, s.db)
	if err != nil {
		c.stale.Store(true)
		return c.history
	}
	c.history, c.loaded = h, time.Now()
	return h
}

func loadRunHistory(ctx context.Context, db *sql.DB) (*runHistory, error) {
	h := &runHistory{runs: map[string][]float64{}, ram: map[string][]int64{}}
	err := eachRow(ctx, db, `WITH runs AS MATERIALIZED (
			SELECT COALESCE(e.task_scope_id,e.id) AS unit,
				SUM(EXTRACT(EPOCH FROM (a.exited_at::timestamptz-a.started_at::timestamptz))) AS seconds,
				MAX(a.exited_at) AS ended,MAX(COALESCE(u.ram_held_peak_bytes,u.ram_peak_bytes,u.ram_bytes)) AS ram
			FROM execution_requests e JOIN attempts a ON a.execution_id=e.id LEFT JOIN attempt_usage u ON u.attempt_id=a.id
			WHERE a.started_at IS NOT NULL AND a.exited_at IS NOT NULL
			AND NOT EXISTS(SELECT 1 FROM gang_members gm WHERE gm.execution_id=e.id AND gm.rank>0)
			GROUP BY 1
		), last AS MATERIALIZED (
			SELECT DISTINCT ON (COALESCE(e.task_scope_id,e.id)) COALESCE(e.task_scope_id,e.id) AS unit,e.id,e.project_scope_id,
				COALESCE(e.queue_scope_id,'') AS queue,e.task_scope_id AS task,e.argv_json,e.state,e.terminal_cause
			FROM execution_requests e
			ORDER BY COALESCE(e.task_scope_id,e.id),e.submitted_at DESC,e.id DESC
		)
		SELECT l.project_scope_id,l.queue,COALESCE(s.external_key,''),l.argv_json,r.seconds::double precision,r.ram
		FROM last l JOIN runs r ON r.unit=l.unit JOIN attempts a ON a.execution_id=l.id
		LEFT JOIN coordination_scopes s ON s.id=l.task
		WHERE l.state='terminal' AND l.terminal_cause='process_exit' AND a.exit_code=0 AND a.exit_signal IS NULL AND r.seconds>0
		ORDER BY r.ended,l.unit`, nil, func(rows *sql.Rows) error {
		var project, queue, task, argv string
		var seconds float64
		var ram sql.NullInt64
		if err := rows.Scan(&project, &queue, &task, &argv, &seconds, &ram); err != nil {
			return err
		}
		for _, key := range estimateKeys(project, queue, task, decodeArgv(argv)) {
			runs := append(h.runs[key], seconds)
			if len(runs) > runHistoryDepth {
				runs = runs[1:]
			}
			h.runs[key] = runs
			if ram.Valid && ram.Int64 > 0 {
				peaks := append(h.ram[key], ram.Int64)
				if len(peaks) > runHistoryDepth {
					peaks = peaks[1:]
				}
				h.ram[key] = peaks
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return h, nil
}

func (h *runHistory) estimate(keys []string) (time.Duration, bool) {
	if h == nil {
		return 0, false
	}
	for _, key := range keys {
		if runs := h.runs[key]; len(runs) != 0 {
			return time.Duration(median(runs) * float64(time.Second)), true
		}
	}
	return 0, false
}

func (h *runHistory) ramPeak(keys []string) (int64, bool) {
	if h == nil {
		return 0, false
	}
	for _, key := range keys[:min(3, len(keys))] {
		if peaks := h.ram[key]; len(peaks) >= ramHistoryMin {
			return slices.Max(peaks), true
		}
	}
	return 0, false
}

func ramToAdmit(peak int64) int64 {
	return peak + peak/4 + ramHeadroom
}

func median(values []float64) float64 {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func remaining(total, done time.Duration) time.Duration {
	if left := total - done; left > 0 {
		return left
	}
	return max(done, overrunFloor)
}

func decodeArgv(argvJSON string) []string {
	var argv []string
	_ = json.Unmarshal([]byte(argvJSON), &argv)
	return argv
}

var valueFlags = map[string]bool{"-X": true, "-W": true}

var runners = map[string]bool{
	"uv": true, "uv.exe": true, "run": true, "--no-sync": true, "python": true, "python.exe": true, "python3": true, "-m": true,
	"pwsh.exe": true, "pwsh": true, "-noprofile": true, "-command": true, "-c": true, "cmd": true, "/c": true,
	"bash": true, "sh": true, "wsl.exe": true, "--exec": true, "env": true,
}

var (
	hexWord      = regexp.MustCompile(`\b[0-9a-f]{7,40}\b`)
	digitRun     = regexp.MustCompile(`\d+`)
	maskedSuffix = regexp.MustCompile(`-#$`)
	knownExt     = regexp.MustCompile(`\.(exe|py|toml|json|ps1|sh)$`)
	commandSplit = regexp.MustCompile(`[\s;&|]+`)
)

func commandBase(word string) string {
	word = strings.TrimRight(strings.ReplaceAll(word, `\`, "/"), "/")
	if i := strings.LastIndex(word, "/"); i >= 0 {
		word = word[i+1:]
	}
	word = knownExt.ReplaceAllString(strings.ToLower(word), "")
	word = hexWord.ReplaceAllString(word, "#")
	return maskedSuffix.ReplaceAllString(word, "")
}

func maskNumbers(text string) string {
	return digitRun.ReplaceAllString(hexWord.ReplaceAllString(strings.ToLower(text), "#"), "#")
}

func estimateKeys(project, queue, task string, argv []string) []string {
	for _, a := range argv {
		if strings.EqualFold(a, "-command") && len(argv) != 0 {
			var words []string
			for _, w := range commandSplit.Split(argv[len(argv)-1], -1) {
				if w != "" && !strings.HasPrefix(w, "$") {
					words = append(words, strings.Trim(w, `'"`))
				}
			}
			argv = words
			break
		}
	}
	var words []string
	for _, a := range argv {
		lower := strings.ToLower(a)
		if runners[lower] || strings.HasSuffix(lower, "uv") || strings.HasSuffix(lower, "uv.exe") || strings.HasSuffix(lower, "pwsh.exe") {
			continue
		}
		words = append(words, a)
	}
	for len(words) != 0 && strings.HasPrefix(words[0], "-") {
		if valueFlags[words[0]] && len(words) > 1 {
			words = words[1:]
		}
		words = words[1:]
	}
	program, sub, config := "", "", ""
	if len(words) != 0 {
		program = commandBase(words[0])
	}
	for i := 1; i < len(words); i++ {
		w := words[i]
		if strings.HasPrefix(w, "-") {
			if (w == "--config" || w == "-c") && i+1 < len(words) {
				config = maskNumbers(commandBase(words[i+1]))
			}
			if valueFlags[w] {
				i++
			}
			continue
		}
		if sub == "" {
			sub = commandBase(w)
		}
		if config == "" && (strings.HasSuffix(w, ".toml") || strings.HasSuffix(w, ".json") || strings.HasSuffix(w, ".yaml")) {
			config = maskNumbers(commandBase(w))
		}
	}
	join := func(parts ...string) string { return strings.Join(parts, "\x00") }
	return []string{
		join("4", project, queue, program, sub, config),
		join("3", project, queue, program, sub),
		join("2", project, queue, maskNumbers(task)),
		join("1", project, queue),
		join("0", project),
	}
}

type planRun struct {
	unit string
	keys []string
}

func loadEstimates(ctx context.Context, tx *sql.Tx, m *planModel, candidates []*planCandidate, history *runHistory) error {
	m.leaseEnds = map[string]time.Time{}
	runOf := func(projectID string, queueID, taskID *string, executionID, argvJSON string) planRun {
		queue, unit, task := "", executionID, ""
		if queueID != nil {
			queue = *queueID
		}
		if taskID != nil {
			unit, task = *taskID, m.labels[*taskID]
		}
		return planRun{unit: unit, keys: estimateKeys(projectID, queue, task, decodeArgv(argvJSON))}
	}
	var units []string
	leaseRuns := map[string]planRun{}
	for _, id := range m.leaseIDs {
		l := m.leases[id]
		r := runOf(l.projectID, l.queueID, l.taskID, l.executionID, l.argvJSON)
		leaseRuns[id] = r
		units = append(units, r.unit)
		l.ramHistory, _ = history.ramPeak(r.keys)
	}
	m.countRAM()
	ooms, err := oomPeaksTx(ctx, tx, candidates)
	if err != nil {
		return err
	}
	candidateRuns := make([]planRun, len(candidates))
	for i, c := range candidates {
		candidateRuns[i] = runOf(c.execution.ProjectScopeID, c.execution.QueueScopeID, c.execution.TaskScopeID, c.execution.ID, c.argvJSON)
		units = append(units, candidateRuns[i].unit)
		peak, known := history.ramPeak(candidateRuns[i].keys)
		c.setRAM(peak, known, ooms[c.execution.ID])
	}
	if history == nil || len(units) == 0 {
		return nil
	}
	done := map[string]time.Duration{}
	err = eachRow(ctx, tx, `SELECT COALESCE(e.task_scope_id,e.id),SUM(EXTRACT(EPOCH FROM (a.exited_at::timestamptz-a.started_at::timestamptz)))::double precision
		FROM execution_requests e JOIN attempts a ON a.execution_id=e.id
		WHERE (e.task_scope_id=ANY($1::text[]) OR e.id=ANY($1::text[])) AND a.started_at IS NOT NULL AND a.exited_at IS NOT NULL
		AND NOT EXISTS(SELECT 1 FROM gang_members gm WHERE gm.execution_id=e.id AND gm.rank>0)
		GROUP BY 1`, []any{units}, func(rows *sql.Rows) error {
		var unit string
		var seconds float64
		if err := rows.Scan(&unit, &seconds); err != nil {
			return err
		}
		done[unit] = time.Duration(max(0, seconds) * float64(time.Second))
		return nil
	})
	if err != nil {
		return err
	}
	var paced []string
	for _, id := range m.leaseIDs {
		if l := m.leases[id]; l.attemptID != "" && !l.suspending && !l.terminating && !l.persistent && !l.attemptExited {
			paced = append(paced, l.attemptID)
		}
	}
	byProgress, err := progressEnds(ctx, tx, paced, m.stamp)
	if err != nil {
		return err
	}
	for _, id := range m.leaseIDs {
		l := m.leases[id]
		if l.suspending || l.terminating || l.weakPersistent() {
			m.leaseEnds[id] = m.stamp.Add(suspendSettle)
			continue
		}
		if l.persistent {
			continue
		}
		if l.attemptExited {
			continue
		}
		if end, ok := byProgress[l.attemptID]; ok {
			m.leaseEnds[id] = end
			continue
		}
		r := leaseRuns[id]
		total, known := history.estimate(r.keys)
		if !known {
			continue
		}
		ran := done[r.unit]
		if started, err := time.Parse(time.RFC3339Nano, l.attemptStarted); err == nil && l.attemptStarted != "" {
			ran += max(0, m.stamp.Sub(started))
		}
		m.leaseEnds[id] = m.stamp.Add(remaining(total, ran))
	}
	for i, c := range candidates {
		if c.execution.Persistent {
			continue
		}
		r := candidateRuns[i]
		if total, known := history.estimate(r.keys); known {
			c.endsIn = remaining(total, done[r.unit])
		}
	}
	return nil
}

func (c *planCandidate) setRAM(peak int64, known bool, oom int64) {
	set := func(d *planDemand) {
		d.ramUnknown = !known || oom > 0
		d.ramNeed, d.ramOOM = 0, oom
		if known {
			d.ramNeed = ramToAdmit(peak)
		}
		if oom > 0 {
			d.ramNeed = max(d.ramNeed, ramToAdmit(oom))
		}
		if d.ramUnknown {
			d.ramNeed = max(d.ramNeed, ramUnknownLeast)
		}
	}
	set(&c.demand)
	for i := range c.ranks {
		set(&c.ranks[i].demand)
	}
}

func oomPeaksTx(ctx context.Context, tx *sql.Tx, candidates []*planCandidate) (map[string]int64, error) {
	peaks := map[string]int64{}
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		ids = append(ids, c.execution.ID)
	}
	if len(ids) == 0 {
		return peaks, nil
	}
	err := eachRow(ctx, tx, `SELECT o.execution_id,COALESCE((d.trigger_json::jsonb->>'ram_peak_bytes')::bigint,0) FROM orchestration_task_executions o
		JOIN orchestration_decisions d ON d.decision_key=o.decision_key
		WHERE o.execution_id=ANY($1::text[]) AND d.reason='oom_restart'`, []any{ids}, func(rows *sql.Rows) error {
		var id string
		var peak int64
		if err := rows.Scan(&id, &peak); err != nil {
			return err
		}
		peaks[id] = max(peaks[id], peak)
		return nil
	})
	return peaks, err
}

func progressEnds(ctx context.Context, tx *sql.Tx, attempts []string, stamp time.Time) (map[string]time.Time, error) {
	ends := map[string]time.Time{}
	if len(attempts) == 0 {
		return ends, nil
	}
	err := eachRow(ctx, tx, `WITH latest AS (
			SELECT DISTINCT ON (attempt_id) attempt_id,observed_at,unit,current,total FROM attempt_progress
			WHERE attempt_id=ANY($1::text[]) ORDER BY attempt_id,observed_at DESC
		)
		SELECT l.attempt_id,l.observed_at,l.current,l.total,f.observed_at,f.current FROM latest l
		JOIN LATERAL (SELECT p.observed_at,p.current FROM attempt_progress p
			WHERE p.attempt_id=l.attempt_id AND p.unit IS NOT DISTINCT FROM l.unit AND p.total=l.total AND p.current IS NOT NULL
			AND p.observed_at>=l.observed_at-$2::double precision*interval '1 second'
			ORDER BY p.observed_at LIMIT 1) f ON true
		WHERE l.current IS NOT NULL AND l.total IS NOT NULL AND l.total>0`, []any{attempts, progressWindow.Seconds()}, func(rows *sql.Rows) error {
		var attempt string
		var at, firstAt time.Time
		var current, total, firstCurrent float64
		if err := rows.Scan(&attempt, &at, &current, &total, &firstAt, &firstCurrent); err != nil {
			return err
		}
		if stamp.Sub(at) > progressFresh {
			return nil
		}
		if current >= total {
			ends[attempt] = stamp.Add(overrunFloor)
			return nil
		}
		span := at.Sub(firstAt)
		if span < progressMinSpan || current <= firstCurrent {
			return nil
		}
		left := time.Duration((total-current)/(current-firstCurrent)*float64(span)) - stamp.Sub(at)
		ends[attempt] = stamp.Add(max(left, overrunFloor))
		return nil
	})
	return ends, err
}
