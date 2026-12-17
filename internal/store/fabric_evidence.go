package store

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"
)

type FabricMeasure struct {
	Node    string `json:"node"`
	Address string `json:"address"`
	Port    int    `json:"port"`
	Send    bool   `json:"send,omitempty"`
}

const rttFresh = 10 * time.Minute

const measureAsked = 15 * time.Minute

type gangLinks struct {
	maxRTT   float64
	minBytes float64
	metered  bool
}

func (g *gangLinks) any() bool { return g == nil || (g.maxRTT == 0 && g.minBytes == 0 && g.metered) }

type linkEvidence struct {
	rtt, bytesPerSecond float64
}

func (m *planModel) loadLinkEvidence(ctx context.Context, tx *sql.Tx) error {
	m.links, m.metered = map[[2]string]linkEvidence{}, map[string]bool{}
	if err := eachRow(ctx, tx, `SELECT node_id FROM fabric_nodes WHERE metered`, nil, func(rows *sql.Rows) error {
		var node string
		if err := rows.Scan(&node); err != nil {
			return err
		}
		m.metered[node] = true
		return nil
	}); err != nil {
		return err
	}
	return eachRow(ctx, tx, `SELECT l.src_node,l.dst_node,l.rtt_ms,l.rtt_at,l.bytes_per_second FROM fabric_links l
		JOIN fabric_nodes a ON a.node_id=l.src_node AND a.routing JOIN fabric_nodes b ON b.node_id=l.dst_node AND b.routing`, nil, func(rows *sql.Rows) error {
		var src, dst string
		var rtt, bps sql.NullFloat64
		var rttAt sql.NullString
		if err := rows.Scan(&src, &dst, &rtt, &rttAt, &bps); err != nil {
			return err
		}
		e := linkEvidence{rtt: -1, bytesPerSecond: -1}
		if t, err := time.Parse(time.RFC3339Nano, rttAt.String); err == nil && rtt.Valid && m.stamp.Sub(t) < rttFresh {
			e.rtt = rtt.Float64
		}
		if bps.Valid {
			e.bytesPerSecond = bps.Float64
		}
		m.links[[2]string{src, dst}] = e
		return nil
	})
}

type linkVerdict struct {
	met, short bool
	missing    [][2]string
}

func (m *planModel) linkMeets(a, b string, want *gangLinks) linkVerdict {
	if want.any() {
		return linkVerdict{met: true}
	}
	if !want.metered && (m.metered[a] || m.metered[b]) {
		return linkVerdict{short: true}
	}
	ab, okAB := m.links[[2]string{a, b}]
	ba, okBA := m.links[[2]string{b, a}]
	if !okAB {
		ab = linkEvidence{rtt: -1, bytesPerSecond: -1}
	}
	if !okBA {
		ba = linkEvidence{rtt: -1, bytesPerSecond: -1}
	}
	var v linkVerdict
	unknown := false
	if want.maxRTT > 0 {
		rtt := math.Inf(1)
		for _, e := range []linkEvidence{ab, ba} {
			if e.rtt >= 0 {
				rtt = math.Min(rtt, e.rtt)
			}
		}
		switch {
		case math.IsInf(rtt, 1):
			unknown = true
		case rtt > want.maxRTT:
			v.short = true
		}
	}
	if want.minBytes > 0 {
		for _, d := range []struct {
			e        linkEvidence
			src, dst string
		}{{ab, a, b}, {ba, b, a}} {
			switch {
			case d.e.bytesPerSecond < 0:
				unknown = true
				v.missing = append(v.missing, [2]string{d.src, d.dst})
			case d.e.bytesPerSecond < want.minBytes:
				v.short = true
			}
		}
	}
	v.met = !v.short && !unknown
	return v
}

func measureRequestsTx(ctx context.Context, tx *sql.Tx, node string) ([]FabricMeasure, error) {
	since := time.Now().Add(-measureAsked).UTC().Format(time.RFC3339Nano)
	var out []FabricMeasure
	err := eachRow(ctx, tx, `SELECT r.src_node,s.address,s.probe_port,false FROM fabric_measure_requests r JOIN fabric_nodes s ON s.node_id=r.src_node
		LEFT JOIN fabric_links l ON l.src_node=r.src_node AND l.dst_node=r.dst_node
		WHERE r.dst_node=$1 AND r.requested_at::timestamptz>$2::timestamptz AND s.probe_port IS NOT NULL
		AND (l.bandwidth_at IS NULL OR l.bandwidth_at::timestamptz<r.requested_at::timestamptz)
		UNION ALL
		SELECT r.dst_node,d.address,d.probe_port,true FROM fabric_measure_requests r JOIN fabric_nodes d ON d.node_id=r.dst_node JOIN fabric_nodes s ON s.node_id=r.src_node
		LEFT JOIN fabric_links l ON l.src_node=r.src_node AND l.dst_node=r.dst_node
		WHERE r.src_node=$1 AND r.requested_at::timestamptz>$2::timestamptz AND d.probe_port IS NOT NULL AND s.probe_port IS NULL
		AND (l.bandwidth_at IS NULL OR l.bandwidth_at::timestamptz<r.requested_at::timestamptz)
		ORDER BY 4,1`, []any{node, since}, func(rows *sql.Rows) error {
		var m FabricMeasure
		if err := rows.Scan(&m.Node, &m.Address, &m.Port, &m.Send); err != nil {
			return err
		}
		out = append(out, m)
		return nil
	})
	return out, err
}

func saveMeasureRequestsTx(ctx context.Context, tx *sql.Tx, links map[[2]string]bool) error {
	stale := time.Now().Add(-measureAsked).UTC().Format(time.RFC3339Nano)
	for l := range links {
		var fresh bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fabric_measure_requests WHERE src_node=$1 AND dst_node=$2 AND requested_at::timestamptz>=$3::timestamptz)`, l[0], l[1], stale).Scan(&fresh); err != nil {
			return err
		}
		if fresh {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_measure_requests(src_node,dst_node,requested_at) VALUES($1,$2,$3)
			ON CONFLICT(src_node,dst_node) DO UPDATE SET requested_at=excluded.requested_at WHERE fabric_measure_requests.requested_at::timestamptz<$4::timestamptz`,
			l[0], l[1], now(), stale); err != nil {
			return err
		}
	}
	return nil
}

func (g *gangLinks) describe() string {
	var parts []string
	if g.maxRTT > 0 {
		parts = append(parts, fmt.Sprintf("a round trip of at most %g ms", g.maxRTT))
	}
	if g.minBytes > 0 {
		parts = append(parts, fmt.Sprintf("at least %g MiB/s each way", g.minBytes/(1<<20)))
	}
	if !g.metered {
		parts = append(parts, "not metered")
	}
	return strings.Join(parts, ", ")
}
