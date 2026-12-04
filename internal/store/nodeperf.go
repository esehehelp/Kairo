package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"time"
)

type nodePerf struct {
	gpu      map[string]float64
	cpu      map[string]float64
	links    map[[2]string]float64
	directed map[[2]string]float64
}

const perfReload = 10 * time.Minute

type perfCache struct {
	mu     sync.Mutex
	perf   *nodePerf
	loaded time.Time
}

func (s *Store) nodePerf(ctx context.Context) *nodePerf {
	c := &s.perf
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.perf != nil && time.Since(c.loaded) < perfReload {
		return c.perf
	}
	p, err := loadNodePerf(ctx, s.db)
	if err != nil {
		if c.perf == nil {
			return &nodePerf{}
		}
		return c.perf
	}
	c.perf, c.loaded = p, time.Now()
	return p
}

func loadNodePerf(ctx context.Context, q queryer) (*nodePerf, error) {
	p := &nodePerf{gpu: map[string]float64{}, cpu: map[string]float64{}, links: map[[2]string]float64{}, directed: map[[2]string]float64{}}
	if err := eachRow(ctx, q, `SELECT src_node,dst_node,bytes_per_second FROM fabric_links WHERE bytes_per_second IS NOT NULL AND bytes_per_second>0`, nil, func(rows *sql.Rows) error {
		var src, dst string
		var bps float64
		if err := rows.Scan(&src, &dst, &bps); err != nil {
			return err
		}
		p.directed[[2]string{src, dst}] = bps
		return nil
	}); err != nil {
		return nil, err
	}
	err := eachRow(ctx, q, `SELECT DISTINCT ON (r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind) r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind,p.metrics_json
		FROM bench_points p JOIN bench_runs r ON r.id=p.run_id
		WHERE r.state='finished' AND p.valid AND (r.class='gpu' AND p.kind='gemm' AND p.phase='reference' OR r.class='cpu' AND p.kind='cpu-compute' AND p.phase='reference'
			OR r.class='network' AND p.kind IN('net-bandwidth-send','net-bandwidth-recv'))
		ORDER BY r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind,r.created_at DESC,p.measured_at DESC`, nil, func(rows *sql.Rows) error {
		var class, device, node, peer, kind, body string
		if err := rows.Scan(&class, &device, &node, &peer, &kind, &body); err != nil {
			return err
		}
		var metrics struct {
			WorkPerSecond float64 `json:"work_per_second"`
		}
		if json.Unmarshal([]byte(body), &metrics) != nil || metrics.WorkPerSecond <= 0 {
			return nil
		}
		switch class {
		case BenchGPU:
			p.gpu[device] = metrics.WorkPerSecond
		case BenchCPU:
			p.cpu[node] = metrics.WorkPerSecond
		case BenchNetwork:
			if peer == "" || peer == node {
				return nil
			}
			key := linkKey(node, peer)
			if have, ok := p.links[key]; !ok || metrics.WorkPerSecond < have {
				p.links[key] = metrics.WorkPerSecond
			}
		}
		return nil
	})
	return p, err
}

func linkKey(a, b string) [2]string {
	if b < a {
		a, b = b, a
	}
	return [2]string{a, b}
}

const defaultLinkBytesPerSecond = 100e6

func (p *nodePerf) link(a, b string) float64 {
	if p != nil {
		if v, ok := p.directed[[2]string{a, b}]; ok {
			return v
		}
		if v, ok := p.links[linkKey(a, b)]; ok {
			return v
		}
	}
	return defaultLinkBytesPerSecond
}
