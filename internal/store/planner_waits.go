package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/orchestration"
	"kairo/internal/store/selectors"
)

func loadPlanCandidates(ctx context.Context, tx *sql.Tx, m *planModel) ([]*planCandidate, error) {
	var candidates []*planCandidate
	var gangIDs []string
	err := eachRow(ctx, tx, `SELECT `+candidateColumns+`,COALESCE(gm.gang_id,'')
		FROM execution_requests e LEFT JOIN gang_members gm ON gm.execution_id=e.id
		WHERE e.state='waiting'
		AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.execution_id=e.id AND l.state!='released')
		AND NOT EXISTS (
			SELECT 1 FROM admission_gates g
			WHERE g.scope_id IN(e.project_scope_id,e.queue_scope_id,e.task_scope_id) AND g.state!='open'
		)
		AND (gm.rank IS NULL OR gm.rank=0)
		ORDER BY e.submitted_at,e.id`, nil, func(rows *sql.Rows) error {
		c := &planCandidate{}
		if err := scanCandidate(rows, &c.executionCandidate, &c.gangID); err != nil {
			return err
		}
		c.bench = m.benchQueue != "" && c.execution.QueueScopeID != nil && *c.execution.QueueScopeID == m.benchQueue
		c.submitted, _ = time.Parse(time.RFC3339Nano, c.execution.SubmittedAt)
		if c.gangID != "" {
			gangIDs = append(gangIDs, c.gangID)
		}
		candidates = append(candidates, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	members := map[string][]gangMember{}
	if len(gangIDs) > 0 {
		err = eachRow(ctx, tx, `SELECT `+candidateColumns+`,gm.gang_id,gm.rank FROM gang_members gm JOIN execution_requests e ON e.id=gm.execution_id
			WHERE gm.gang_id=ANY($1::text[]) ORDER BY gm.gang_id,gm.rank`, []any{gangIDs}, func(rows *sql.Rows) error {
			var member gangMember
			var gangID string
			if err := scanCandidate(rows, &member.candidate, &gangID, &member.rank); err != nil {
				return err
			}
			members[gangID] = append(members[gangID], member)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	links := map[string]*gangLinks{}
	if len(gangIDs) > 0 {
		err = eachRow(ctx, tx, `SELECT id,COALESCE(max_rtt_ms,0),COALESCE(min_bytes_per_second,0),metered FROM execution_gangs WHERE id=ANY($1::text[])`, []any{gangIDs}, func(rows *sql.Rows) error {
			var id string
			var l gangLinks
			if err := rows.Scan(&id, &l.maxRTT, &l.minBytes, &l.metered); err != nil {
				return err
			}
			if !l.any() {
				links[id] = &l
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for _, c := range candidates {
		c.links = links[c.gangID]
	}
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		ids = append(ids, c.execution.ID)
	}
	if err = loadInputsWaits(ctx, tx, candidates, ids); err != nil {
		return nil, err
	}
	if err = loadStoreMoveWaits(ctx, tx, candidates, ids); err != nil {
		return nil, err
	}
	for _, c := range candidates {
		if c.secretWait, err = secretWaitTx(ctx, tx, m.secretKeyID, c); err != nil {
			return nil, err
		}
	}
	if err = loadCandidateOutputs(ctx, tx, m, candidates, ids); err != nil {
		return nil, err
	}
	for _, gang := range members {
		for _, member := range gang {
			ids = append(ids, member.candidate.execution.ID)
		}
	}
	demands, err := loadDemandsTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	unnamed, err := storeUnnamedTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	streams, err := loadStreamsTx(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	if len(streams) != 0 {
		waiting := make([][]orchestration.StreamDecl, 0, len(streams))
		for _, decls := range streams {
			waiting = append(waiting, decls)
		}
		if err = m.loadRawRoom(ctx, tx, waiting...); err != nil {
			return nil, err
		}
	}
	var scopes []string
	for _, c := range candidates {
		scopes = append(scopes, c.execution.ProjectScopeID)
		if c.execution.TaskScopeID != nil {
			scopes = append(scopes, *c.execution.TaskScopeID)
		}
	}
	if err = m.loadLabels(ctx, tx, scopes); err != nil {
		return nil, err
	}
	for _, c := range candidates {
		task := c.execution.ProjectScopeID
		if c.execution.TaskScopeID != nil {
			task = *c.execution.TaskScopeID
		}
		c.label = m.labels[c.execution.ProjectScopeID] + "/" + m.labels[task]
		c.demand = demands[c.execution.ID]
		c.demand.persistent = c.execution.Persistent
		c.demand.persistentStrong = c.execution.PersistentStrong
		c.demand.chooseStore = unnamed[c.execution.ID]
		c.demand.project = c.execution.ProjectScopeID
		c.demand.container = selectors.Container(c.selectorJSON)
		c.demand.streams = streams[c.execution.ID]
		if c.output != nil && c.output.home != nil {
			c.demand.homeNode, c.demand.homeStore = c.output.home.NodeID, c.output.home.StoreID
		}
		for _, member := range members[c.gangID] {
			demand := demands[member.candidate.execution.ID]
			demand.persistent = c.execution.Persistent
			demand.persistentStrong = c.execution.PersistentStrong
			demand.chooseStore = unnamed[member.candidate.execution.ID]
			demand.project = c.execution.ProjectScopeID
			demand.container = selectors.Container(member.candidate.selectorJSON)
			demand.streams = streams[member.candidate.execution.ID]
			c.ranks = append(c.ranks, planRank{rank: member.rank, candidate: member.candidate, demand: demand})
		}
	}
	pending, err := loadPendingCandidates(ctx, tx, m)
	if err != nil {
		return nil, err
	}
	candidates = append(candidates, pending...)
	m.waiters = make(map[string]string, len(candidates))
	for _, c := range candidates {
		m.waiters[c.execution.ID] = c.label
		if c.pending {
			m.waiters[c.execution.ID] = c.label + " (not submitted yet)"
		}
	}
	return candidates, nil
}

func loadDemandsTx(ctx context.Context, tx *sql.Tx, executionIDs []string) (map[string]planDemand, error) {
	requests := map[string][]requestRow{}
	err := eachRow(ctx, tx, `SELECT execution_id,id,request_type,kind,quantity,filesystem,constraints_json,policy_json FROM resource_requests
		WHERE execution_id=ANY($1::text[]) ORDER BY execution_id,request_type DESC,id`, []any{executionIDs}, func(rows *sql.Rows) error {
		var executionID string
		var r requestRow
		if err := rows.Scan(&executionID, &r.ID, &r.Type, &r.Kind, &r.Quantity, &r.Filesystem, &r.Constraints, &r.Policy); err != nil {
			return err
		}
		requests[executionID] = append(requests[executionID], r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	demands := make(map[string]planDemand, len(executionIDs))
	for _, id := range executionIDs {
		demands[id] = demandOf(requests[id])
	}
	err = eachRow(ctx, tx, `SELECT id,ports_json FROM execution_requests WHERE id=ANY($1::text[]) AND ports_json IS NOT NULL`, []any{executionIDs}, func(rows *sql.Rows) error {
		var id string
		var raw sql.NullString
		if err := rows.Scan(&id, &raw); err != nil {
			return err
		}
		ports, err := decodePorts(raw)
		if err != nil {
			return err
		}
		d := demands[id]
		for _, p := range ports {
			d.ports = append(d.ports, p.Host)
		}
		demands[id] = d
		return nil
	})
	return demands, err
}

func demandOf(requests []requestRow) planDemand {
	var d planDemand
	groups := map[string]int{}
	for _, r := range requests {
		if r.Type == "exclusive" {
			g := gpuDemand{count: r.Quantity}
			_ = json.Unmarshal([]byte(r.Constraints), &g.constraints)
			_ = json.Unmarshal([]byte(r.Policy), &g.policy)
			d.gpus = append(d.gpus, g)
			continue
		}
		if r.Kind == "cpu" || r.Kind == "ram" {
			continue
		}
		var constraints map[string]int64
		_ = json.Unmarshal([]byte(r.Constraints), &constraints)
		key := r.Kind + "\x00" + r.Filesystem
		if i, ok := groups[key]; ok {
			d.capacity[i].quantity += r.Quantity
			d.capacity[i].minFreeAfter = max(d.capacity[i].minFreeAfter, constraints["min_free_after_bytes"])
			continue
		}
		groups[key] = len(d.capacity)
		d.capacity = append(d.capacity, capDemand{kind: r.Kind, filesystem: r.Filesystem, quantity: r.Quantity, minFreeAfter: constraints["min_free_after_bytes"]})
	}
	sort.SliceStable(d.capacity, func(i, j int) bool {
		if d.capacity[i].kind != d.capacity[j].kind {
			return d.capacity[i].kind < d.capacity[j].kind
		}
		return d.capacity[i].filesystem < d.capacity[j].filesystem
	})
	return d
}

const waitRefresh = 30 * time.Second

const waitHistoryDetail = 240

func endWaitHistoryTx(ctx context.Context, tx *sql.Tx, executionID, at string) error {
	_, err := tx.ExecContext(ctx, `UPDATE admission_wait_history SET ended_at=GREATEST($2::timestamptz,started_at) WHERE execution_id=$1 AND ended_at IS NULL`, executionID, at)
	return err
}

func startWaitHistoryTx(ctx context.Context, tx *sql.Tx, executionID string, w planWait, at string) error {
	if err := endWaitHistoryTx(ctx, tx, executionID, at); err != nil {
		return err
	}
	detail := w.message
	if len(detail) > waitHistoryDetail {
		detail = strings.ToValidUTF8(detail[:waitHistoryDetail], "")
	}
	var node any
	if w.node != "" {
		node = w.node
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO admission_wait_history(execution_id,reason_code,node_id,detail,started_at) VALUES($1,$2,$3,$4,$5::timestamptz)`, executionID, w.reason, node, detail, at)
	return err
}

func saveWaitsTx(ctx context.Context, tx *sql.Tx, waits map[string]planWait, complete bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT execution_id,reason_code,COALESCE(node_id,''),detail_json,updated_at FROM admission_waits`)
	if err != nil {
		return err
	}
	existing := map[string]planWait{}
	fresh := map[string]bool{}
	for rows.Next() {
		var executionID, detail, updated string
		var w planWait
		if err = rows.Scan(&executionID, &w.reason, &w.node, &detail, &updated); err != nil {
			rows.Close()
			return err
		}
		if at, parseErr := time.Parse(time.RFC3339Nano, updated); parseErr == nil && time.Since(at) < waitRefresh {
			fresh[executionID] = true
		}
		var d map[string]string
		_ = json.Unmarshal([]byte(detail), &d)
		w.message = d["message"]
		existing[executionID] = w
	}
	if err = rows.Close(); err != nil {
		return err
	}
	stamp := now()
	for executionID := range existing {
		if _, still := waits[executionID]; complete && !still {
			if _, err = tx.ExecContext(ctx, `DELETE FROM admission_waits WHERE execution_id=$1`, executionID); err != nil {
				return err
			}
			if err = endWaitHistoryTx(ctx, tx, executionID, stamp); err != nil {
				return err
			}
		}
	}
	for executionID, w := range waits {
		if old, ok := existing[executionID]; ok && (old == w || fresh[executionID] && old.reason == w.reason && old.node == w.node) {
			continue
		}
		if old, ok := existing[executionID]; !ok || old.reason != w.reason || old.node != w.node {
			if err = startWaitHistoryTx(ctx, tx, executionID, w, stamp); err != nil {
				return err
			}
		}
		detail, _ := json.Marshal(map[string]string{"message": w.message})
		var node any
		if w.node != "" {
			node = w.node
		}
		since := stamp
		if old, ok := existing[executionID]; ok && old.reason == w.reason {
			if err = tx.QueryRowContext(ctx, `SELECT since FROM admission_waits WHERE execution_id=$1`, executionID).Scan(&since); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO admission_waits(execution_id,reason_code,node_id,detail_json,since,updated_at) VALUES($1,$2,$3,$4,$5,$6)
			ON CONFLICT(execution_id) DO UPDATE SET reason_code=excluded.reason_code,node_id=excluded.node_id,detail_json=excluded.detail_json,since=excluded.since,updated_at=excluded.updated_at`,
			executionID, w.reason, node, string(detail), since, stamp); err != nil {
			return err
		}
	}
	return nil
}

func saveNodeAlertsTx(ctx context.Context, tx *sql.Tx, m *planModel) error {
	current := map[[2]string]string{}
	for node, messages := range m.lowDisk {
		for _, message := range messages {
			filesystem, _, _ := strings.Cut(message, " has ")
			current[[2]string{node, filesystem}] = message
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT node_id,subject FROM node_alerts WHERE kind='disk_low_watermark'`)
	if err != nil {
		return err
	}
	existing := map[[2]string]bool{}
	for rows.Next() {
		var k [2]string
		if err = rows.Scan(&k[0], &k[1]); err != nil {
			rows.Close()
			return err
		}
		existing[k] = true
	}
	if err = rows.Close(); err != nil {
		return err
	}
	stamp := now()
	for k := range existing {
		if _, still := current[k]; still {
			continue
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM node_alerts WHERE node_id=$1 AND kind='disk_low_watermark' AND subject=$2`, k[0], k[1]); err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "disk_watermark_cleared", nil, "node", k[0], nil, map[string]string{"filesystem": k[1]}); err != nil {
			return err
		}
	}
	for k, message := range current {
		if existing[k] {
			continue
		}
		detail, _ := json.Marshal(map[string]string{"message": message})
		if _, err = tx.ExecContext(ctx, `INSERT INTO node_alerts(node_id,kind,subject,detail_json,since) VALUES($1,'disk_low_watermark',$2,$3,$4)`, k[0], k[1], string(detail), stamp); err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "disk_low_watermark", nil, "node", k[0], nil, map[string]string{"filesystem": k[1], "message": message}); err != nil {
			return err
		}
	}
	return nil
}

type AttemptUsage struct {
	RAMBytes, DiskWrittenBytes *int64
	CPUMillis                  *int64

	CPUPeakMillis, CPUTimeMillis, CPUCoveredMillis *int64

	RAMHeldBytes, RAMHeldPeakBytes *int64
}

func (s *Store) RecordAttemptUsage(ctx context.Context, attemptID string, u AttemptUsage) error {
	result, err := s.execUnlocked(ctx, `INSERT INTO attempt_usage(attempt_id,ram_bytes,disk_written_bytes,cpu_millis,observed_at,ram_peak_bytes,cpu_peak_millis,cpu_time_ms,cpu_covered_ms,ram_held_bytes,ram_held_peak_bytes)
		SELECT id,$1::bigint,$2::bigint,$3::bigint,$4,$1::bigint,GREATEST($3::bigint,$6::bigint),$7::bigint,$8::bigint,$9::bigint,GREATEST($9::bigint,$10::bigint) FROM attempts WHERE id=$5
		ON CONFLICT(attempt_id) DO UPDATE SET ram_bytes=COALESCE(excluded.ram_bytes,attempt_usage.ram_bytes),
			disk_written_bytes=COALESCE(excluded.disk_written_bytes,attempt_usage.disk_written_bytes),cpu_millis=COALESCE(excluded.cpu_millis,attempt_usage.cpu_millis),
			observed_at=CASE WHEN excluded.ram_bytes IS NULL AND excluded.cpu_millis IS NULL AND excluded.ram_held_bytes IS NULL THEN attempt_usage.observed_at ELSE excluded.observed_at END,
			ram_peak_bytes=GREATEST(attempt_usage.ram_peak_bytes,excluded.ram_peak_bytes),
			cpu_peak_millis=GREATEST(attempt_usage.cpu_peak_millis,excluded.cpu_peak_millis),
			cpu_time_ms=CASE WHEN excluded.cpu_covered_ms>=COALESCE(attempt_usage.cpu_covered_ms,0) THEN excluded.cpu_time_ms ELSE attempt_usage.cpu_time_ms END,
			cpu_covered_ms=GREATEST(attempt_usage.cpu_covered_ms,excluded.cpu_covered_ms),
			ram_held_bytes=COALESCE(excluded.ram_held_bytes,attempt_usage.ram_held_bytes),
			ram_held_peak_bytes=GREATEST(attempt_usage.ram_held_peak_bytes,excluded.ram_held_peak_bytes)`,
		u.RAMBytes, u.DiskWrittenBytes, u.CPUMillis, now(), attemptID, u.CPUPeakMillis, u.CPUTimeMillis, u.CPUCoveredMillis, u.RAMHeldBytes, u.RAMHeldPeakBytes)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

type AdmissionWait struct {
	ExecutionID string  `json:"execution_id"`
	Reason      string  `json:"reason"`
	NodeID      *string `json:"node_id,omitempty"`
	Message     string  `json:"message"`
	Since       string  `json:"since"`
}

func (s *Store) AdmissionWaits(ctx context.Context, executionIDs []string) (map[string]AdmissionWait, error) {
	waits := map[string]AdmissionWait{}
	err := eachRow(ctx, s.db, `SELECT execution_id,reason_code,node_id,detail_json,since FROM admission_waits WHERE execution_id=ANY($1::text[])`, []any{executionIDs}, func(rows *sql.Rows) error {
		var w AdmissionWait
		var detail string
		if err := rows.Scan(&w.ExecutionID, &w.Reason, &w.NodeID, &detail, &w.Since); err != nil {
			return err
		}
		var d map[string]string
		_ = json.Unmarshal([]byte(detail), &d)
		w.Message = d["message"]
		waits[w.ExecutionID] = w
		return nil
	})
	return waits, err
}

func formatBytes(n int64) string {
	return fmt.Sprintf("%.1f GiB", float64(n)/float64(1<<30))
}

func unique(values []string) []string {
	seen := map[string]bool{}
	out := values[:0]
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}
