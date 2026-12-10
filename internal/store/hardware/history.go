package hardware

import (
	"context"
	"database/sql"
	"fmt"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
	"math"
	"slices"
	"sort"
	"time"
)

const HistoryInterval = 30 * time.Second

func RecordHistoryTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	added, err := tx.ExecContext(ctx, `INSERT INTO resource_history(resource_id,sampled_at,total_bytes,free_bytes,utilization,reserved,temperature_c)
		SELECT $1,$2::timestamptz,$3,$4,$5,
			(SELECT CASE WHEN r.kind IN('cpu','ram') THEN
				(SELECT COALESCE(SUM(CASE WHEN r.kind='ram' THEN COALESCE(u.ram_held_bytes,u.ram_bytes,0) ELSE COALESCE(u.cpu_millis,0) END),0)
					FROM leases l JOIN executors x ON x.id=l.executor_id LEFT JOIN attempt_usage u ON u.attempt_id=l.attempt_id
					WHERE x.node_id=r.node_id AND l.state IN `+dbtx.LiveLeaseStates+`)
				ELSE (SELECT COALESCE(SUM(li.quantity),0) FROM lease_items li JOIN leases l ON l.id=li.lease_id WHERE li.resource_id=$1 AND l.state IN `+dbtx.LiveLeaseStates+`) END
				FROM resource_instances r WHERE r.id=$1),$7
		WHERE NOT EXISTS(SELECT 1 FROM resource_history WHERE resource_id=$1 AND sampled_at>$2::timestamptz-$6*interval '1 second' AND sampled_at<$2::timestamptz+$6*interval '1 second')
		ON CONFLICT DO NOTHING`,
		o.ResourceID, o.ObservedAt, o.TotalBytes, o.FreeBytes, o.Utilization, HistoryInterval.Seconds(), o.TemperatureC)
	if err != nil {
		return err
	}
	if n, _ := added.RowsAffected(); n != 1 {
		return nil
	}
	return recordRawToBringTx(ctx, tx, o)
}

func recordRawToBringTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	var kind, node, filesystem string
	if err := tx.QueryRowContext(ctx, `SELECT kind,node_id,stable_identity FROM resource_instances WHERE id=$1`, o.ResourceID).Scan(&kind, &node, &filesystem); err != nil || kind != "disk" {
		return nil
	}
	raws, err := data.LoadRawNeedsTx(ctx, tx)
	if err != nil {
		return err
	}
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	var total int64
	for _, d := range declared {
		if d.Node == node && d.Filesystem == filesystem {
			total += raws.ToBring(d.ID)
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE resource_history SET raw_to_bring=$1 WHERE resource_id=$2 AND sampled_at=$3::timestamptz`, total, o.ResourceID, o.ObservedAt)
	return err
}

func recordDeviceHistoryTx(ctx context.Context, tx *sql.Tx, device string, at time.Time, s DeviceSample) error {
	var clock *float64
	if s.SMClockMHz != nil {
		v := float64(*s.SMClockMHz)
		clock = &v
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO device_history(device,sampled_at,power_w,power_limit_w,sm_clock_mhz,mem_util)
		SELECT $1,$2::timestamptz,$3,$4,$5,$6
		WHERE NOT EXISTS(SELECT 1 FROM device_history WHERE device=$1 AND sampled_at>$2::timestamptz-$7*interval '1 second' AND sampled_at<$2::timestamptz+$7*interval '1 second')
		ON CONFLICT DO NOTHING`,
		device, at.UTC().Format(time.RFC3339Nano), s.PowerW, s.PowerLimitW, clock, s.MemUtilization, HistoryInterval.Seconds())
	return err
}

func (s *Store) PruneHistory(ctx context.Context, olderThan time.Duration) (int, error) {
	cutoff := time.Now().Add(-olderThan).UTC().Format(time.RFC3339Nano)
	removed := 0
	for _, table := range []string{"resource_history", "device_history"} {
		for {
			result, err := s.execUnlocked(ctx, `DELETE FROM `+table+` WHERE ctid IN (SELECT ctid FROM `+table+` WHERE sampled_at<$1::timestamptz LIMIT $2)`, cutoff, dbtx.PruneBatch)
			if err != nil {
				return removed, err
			}
			n, _ := result.RowsAffected()
			removed += int(n)
			if n < dbtx.PruneBatch {
				break
			}
			select {
			case <-ctx.Done():
				return removed, ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	return removed, nil
}

type HardwareSeries struct {
	Key       string                `json:"key"`
	Kind      string                `json:"kind"`
	Nodes     []string              `json:"nodes"`
	Resources []string              `json:"resources,omitempty"`
	T         []int64               `json:"t"`
	Metrics   map[string][]*float64 `json:"metrics"`
}

type HardwareSamples struct {
	Since       string           `json:"since"`
	Until       string           `json:"until"`
	StepSeconds int64            `json:"step_seconds"`
	Series      []HardwareSeries `json:"series"`
}

var metricsOf = map[string][]string{
	"gpu":      {"util", "mem_used", "mem_total", "power_w", "power_limit_w", "sm_clock_mhz", "mem_util", "temperature_max_c"},
	"cpu":      {"total", "reserved", "power_w"},
	"ram":      {"used", "total", "reserved"},
	"disk":     {"used", "total", "reserved", "raw_to_bring", "temperature_max_c"},
	"host_cpu": {"power_w"},
}

func (s *Store) HardwareSamples(ctx context.Context, since, until time.Time, step time.Duration, keys []string) (HardwareSamples, error) {
	out := HardwareSamples{Since: since.UTC().Format(time.RFC3339), Until: until.UTC().Format(time.RFC3339), StepSeconds: int64(step / time.Second), Series: []HardwareSeries{}}
	want := func(key string) bool { return len(keys) == 0 || slices.Contains(keys, key) }
	type builder struct {
		series  *HardwareSeries
		buckets map[int64]map[string]float64
	}
	builders := map[string]*builder{}
	get := func(key, kind string) *builder {
		b := builders[key]
		if b == nil {
			b = &builder{series: &HardwareSeries{Key: key, Kind: kind, Nodes: []string{}}, buckets: map[int64]map[string]float64{}}
			builders[key] = b
		}
		return b
	}
	set := func(b *builder, bucket time.Time, metric string, value sql.NullFloat64) {
		if !value.Valid || !slices.Contains(metricsOf[b.series.Kind], metric) {
			return
		}
		ms := bucket.UnixMilli()
		if b.buckets[ms] == nil {
			b.buckets[ms] = map[string]float64{}
		}
		b.buckets[ms][metric] = value.Float64
	}
	err := dbtx.EachRow(ctx, s.db, `SELECT `+deviceKey+`,r.kind,r.node_id,r.id FROM resource_instances r WHERE r.kind IN('gpu','cpu','ram','disk') ORDER BY r.node_id,r.id`, nil, func(rows *sql.Rows) error {
		var key, kind, node, resourceID string
		if err := rows.Scan(&key, &kind, &node, &resourceID); err != nil {
			return err
		}
		if !want(key) {
			return nil
		}
		series := get(key, kind).series
		if !slices.Contains(series.Nodes, node) {
			series.Nodes = append(series.Nodes, node)
		}
		series.Resources = append(series.Resources, resourceID)
		return nil
	})
	if err != nil {
		return out, err
	}
	interval := fmt.Sprintf("%d seconds", int64(step/time.Second))
	err = dbtx.EachRow(ctx, s.db, `SELECT `+deviceKey+`,date_bin($3::interval,h.sampled_at,$1::timestamptz),
			AVG(h.utilization),AVG(h.total_bytes-h.free_bytes),AVG(h.total_bytes),AVG(h.reserved),MAX(h.temperature_c),AVG(h.raw_to_bring)
		FROM resource_history h JOIN resource_instances r ON r.id=h.resource_id
		WHERE h.sampled_at>=$1::timestamptz AND h.sampled_at<$2::timestamptz AND r.kind IN('gpu','cpu','ram','disk')
		GROUP BY 1,2`, []any{out.Since, out.Until, interval}, func(rows *sql.Rows) error {
		var key string
		var bucket time.Time
		var util, used, total, reserved, temperature, rawToBring sql.NullFloat64
		if err := rows.Scan(&key, &bucket, &util, &used, &total, &reserved, &temperature, &rawToBring); err != nil {
			return err
		}
		b := builders[key]
		if b == nil {
			return nil
		}
		set(b, bucket, "temperature_max_c", temperature)
		switch b.series.Kind {
		case "gpu":
			set(b, bucket, "util", util)
			set(b, bucket, "mem_used", used)
			set(b, bucket, "mem_total", total)
		default:
			set(b, bucket, "used", used)
			set(b, bucket, "total", total)
			set(b, bucket, "reserved", reserved)
			set(b, bucket, "raw_to_bring", rawToBring)
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	hostNodes := map[string][]string{}
	if spec, err := DeclaredSpec(ctx, s.db); err == nil {
		for _, host := range spec.Hosts {
			if device := HostCPUDevice(host.ID); want(device) {
				hostNodes[device] = host.Nodes
			}
		}
	}
	devices := make([]string, 0, len(builders)+len(hostNodes))
	for key, b := range builders {
		if b.series.Kind == "gpu" || b.series.Kind == "cpu" {
			devices = append(devices, key)
		}
	}
	for device := range hostNodes {
		devices = append(devices, device)
	}
	err = dbtx.EachRow(ctx, s.db, `SELECT device,date_bin($3::interval,sampled_at,$1::timestamptz),
			AVG(power_w),AVG(power_limit_w),AVG(sm_clock_mhz),AVG(mem_util)
		FROM device_history WHERE device=ANY($4::text[]) AND sampled_at>=$1::timestamptz AND sampled_at<$2::timestamptz
		GROUP BY 1,2`, []any{out.Since, out.Until, interval, devices}, func(rows *sql.Rows) error {
		var device string
		var bucket time.Time
		var power, limit, clock, memUtil sql.NullFloat64
		if err := rows.Scan(&device, &bucket, &power, &limit, &clock, &memUtil); err != nil {
			return err
		}
		b := builders[device]
		if b == nil {
			nodes, ok := hostNodes[device]
			if !ok {
				return nil
			}
			b = get(device, "host_cpu")
			b.series.Nodes = append(b.series.Nodes, nodes...)
		}
		set(b, bucket, "power_w", power)
		set(b, bucket, "power_limit_w", limit)
		set(b, bucket, "sm_clock_mhz", clock)
		set(b, bucket, "mem_util", memUtil)
		return nil
	})
	if err != nil {
		return out, err
	}
	for _, b := range builders {
		times := make([]int64, 0, len(b.buckets))
		for ms := range b.buckets {
			times = append(times, ms)
		}
		slices.Sort(times)
		b.series.T = times
		b.series.Metrics = map[string][]*float64{}
		for _, metric := range metricsOf[b.series.Kind] {
			values := make([]*float64, len(times))
			for i, ms := range times {
				if v, ok := b.buckets[ms][metric]; ok && !math.IsNaN(v) {
					values[i] = &v
				}
			}
			b.series.Metrics[metric] = values
		}
		out.Series = append(out.Series, *b.series)
	}
	sort.Slice(out.Series, func(i, j int) bool {
		a, b := out.Series[i], out.Series[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Key < b.Key
	})
	return out, nil
}

type LeaseInterval struct {
	Key         string  `json:"key"`
	ResourceID  string  `json:"resource_id"`
	Kind        string  `json:"kind"`
	Node        string  `json:"node"`
	LeaseID     string  `json:"lease_id"`
	State       string  `json:"state"`
	ExecutionID string  `json:"execution_id"`
	Project     string  `json:"project"`
	Queue       string  `json:"queue"`
	Task        string  `json:"task"`
	Quantity    int64   `json:"quantity"`
	Start       string  `json:"start"`
	End         *string `json:"end"`
}

func (s *Store) LeaseIntervals(ctx context.Context, since, until time.Time, keys []string) ([]LeaseInterval, error) {
	out := []LeaseInterval{}
	err := dbtx.EachRow(ctx, s.db, `SELECT key,resource_id,kind,node_id,lease_id,state,execution_id,project,queue,task,quantity,created_at,ended_at FROM (
		SELECT `+deviceKey+` AS key,r.id AS resource_id,r.kind,r.node_id,l.id AS lease_id,l.state,e.id AS execution_id,p.external_key AS project,COALESCE(q.external_key,'') AS queue,COALESCE(t.external_key,'') AS task,li.quantity,l.created_at,
			CASE WHEN l.state='released' THEN COALESCE(l.released_at,l.releasing_at,l.stale_at,l.activated_at,l.prepared_at,l.created_at) END AS ended_at
		FROM lease_items li JOIN leases l ON l.id=li.lease_id JOIN resource_instances r ON r.id=li.resource_id
		JOIN execution_requests e ON e.id=l.execution_id JOIN coordination_scopes p ON p.id=e.project_scope_id
		LEFT JOIN coordination_scopes q ON q.id=e.queue_scope_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE li.kind NOT IN('cpu','ram') AND l.created_at::timestamptz<$2::timestamptz
		AND (l.state<>'released' OR COALESCE(l.released_at,l.releasing_at,l.stale_at,l.activated_at,l.prepared_at,l.created_at)::timestamptz>$1::timestamptz)
		UNION ALL
		SELECT `+deviceKey+`,r.id,r.kind,r.node_id,l.id,l.state,e.id,p.external_key,COALESCE(q.external_key,''),COALESCE(t.external_key,''),
			CASE WHEN r.kind='ram' THEN COALESCE(u.ram_held_peak_bytes,u.ram_peak_bytes,0) ELSE COALESCE(u.cpu_peak_millis,u.cpu_millis,0) END,l.created_at,
			CASE WHEN l.state='released' THEN COALESCE(l.released_at,l.releasing_at,l.stale_at,l.activated_at,l.prepared_at,l.created_at) END
		FROM resource_instances r JOIN executors x ON x.node_id=r.node_id JOIN leases l ON l.executor_id=x.id
		LEFT JOIN attempt_usage u ON u.attempt_id=l.attempt_id
		JOIN execution_requests e ON e.id=l.execution_id JOIN coordination_scopes p ON p.id=e.project_scope_id
		LEFT JOIN coordination_scopes q ON q.id=e.queue_scope_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE r.kind IN('cpu','ram') AND l.created_at::timestamptz<$2::timestamptz
		AND (l.state<>'released' OR COALESCE(l.released_at,l.releasing_at,l.stale_at,l.activated_at,l.prepared_at,l.created_at)::timestamptz>$1::timestamptz)
		) v ORDER BY key,created_at::timestamptz,lease_id`,
		[]any{since.UTC().Format(time.RFC3339Nano), until.UTC().Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
			var v LeaseInterval
			var end sql.NullString
			if err := rows.Scan(&v.Key, &v.ResourceID, &v.Kind, &v.Node, &v.LeaseID, &v.State, &v.ExecutionID, &v.Project, &v.Queue, &v.Task, &v.Quantity, &v.Start, &end); err != nil {
				return err
			}
			if len(keys) != 0 && !slices.Contains(keys, v.Key) {
				return nil
			}
			if end.Valid {
				v.End = &end.String
			}
			out = append(out, v)
			return nil
		})
	return out, err
}
