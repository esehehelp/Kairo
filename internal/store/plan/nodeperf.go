package plan

import (
	"context"
	"database/sql"
	"encoding/json"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/hardware"
)

type NodePerf struct {
	GPU      map[string]float64
	CPU      map[string]float64
	Links    map[[2]string]float64
	Directed map[[2]string]float64
}

func LoadNodePerf(ctx context.Context, q dbtx.Queryer) (*NodePerf, error) {
	p := &NodePerf{GPU: map[string]float64{}, CPU: map[string]float64{}, Links: map[[2]string]float64{}, Directed: map[[2]string]float64{}}
	if err := dbtx.EachRow(ctx, q, `SELECT src_node,dst_node,bytes_per_second FROM fabric_links WHERE bytes_per_second IS NOT NULL AND bytes_per_second>0`, nil, func(rows *sql.Rows) error {
		var src, dst string
		var bps float64
		if err := rows.Scan(&src, &dst, &bps); err != nil {
			return err
		}
		p.Directed[[2]string{src, dst}] = bps
		return nil
	}); err != nil {
		return nil, err
	}
	err := dbtx.EachRow(ctx, q, `SELECT DISTINCT ON (r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind) r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind,p.metrics_json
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
		case hardware.BenchGPU:
			p.GPU[device] = metrics.WorkPerSecond
		case hardware.BenchCPU:
			p.CPU[node] = metrics.WorkPerSecond
		case hardware.BenchNetwork:
			if peer == "" || peer == node {
				return nil
			}
			key := LinkKey(node, peer)
			if have, ok := p.Links[key]; !ok || metrics.WorkPerSecond < have {
				p.Links[key] = metrics.WorkPerSecond
			}
		}
		return nil
	})
	return p, err
}

func LinkKey(a, b string) [2]string {
	if b < a {
		a, b = b, a
	}
	return [2]string{a, b}
}

const DefaultLinkBytesPerSecond = 100e6

func (p *NodePerf) Link(a, b string) float64 {
	if p != nil {
		if v, ok := p.Directed[[2]string{a, b}]; ok {
			return v
		}
		if v, ok := p.Links[LinkKey(a, b)]; ok {
			return v
		}
	}
	return DefaultLinkBytesPerSecond
}
