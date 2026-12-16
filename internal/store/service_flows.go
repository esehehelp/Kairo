package store

import (
	"context"
	"database/sql"
	"fmt"
	"net/netip"
	"strings"
	"time"
)

type ServiceFlow struct {
	VNI      int    `json:"vni"`
	Src      string `json:"src"`
	Dst      string `json:"dst"`
	Port     int    `json:"port"`
	Packets  int64  `json:"packets"`
	Bytes    int64  `json:"bytes"`
	NodeID   string `json:"node_id,omitempty"`
	SrcLabel string `json:"src_label,omitempty"`
	DstLabel string `json:"dst_label,omitempty"`
	First    string `json:"first_seen,omitempty"`
	Last     string `json:"last_seen,omitempty"`
}

const (
	AlertServicePolicy = "service_policy"
	serviceFlowsMax    = 4096
	serviceFlowsKept   = 14 * 24 * time.Hour
	serviceFlowsRecent = 24 * time.Hour
)

func usableServiceFlows(flows []ServiceFlow) []ServiceFlow {
	var out []ServiceFlow
	for _, f := range flows {
		src, errS := netip.ParseAddr(f.Src)
		dst, errD := netip.ParseAddr(f.Dst)
		if errS != nil || errD != nil || !src.Is4() || !dst.Is4() || f.Port < 0 || f.Port > 65535 || f.Packets < 0 || f.Bytes < 0 || f.VNI <= 0 {
			continue
		}
		out = append(out, f)
		if len(out) == serviceFlowsMax {
			break
		}
	}
	return out
}

func (s *Store) recordServiceFlowsTx(ctx context.Context, tx *sql.Tx, nodeID string, flows []ServiceFlow, t string) error {
	flows = usableServiceFlows(flows)
	if len(flows) == 0 {
		return nil
	}
	service := map[int]bool{}
	err := eachRow(ctx, tx, `SELECT vni FROM fabric_segments WHERE purpose='service'`, nil, func(rows *sql.Rows) error {
		var vni int
		if err := rows.Scan(&vni); err != nil {
			return err
		}
		service[vni] = true
		return nil
	})
	if err != nil {
		return err
	}
	labels := map[string]string{}
	err = eachRow(ctx, tx, `SELECT sa.vni,split_part(sa.address,'/',1),p.external_key,COALESCE(s.external_key,'') FROM fabric_service_addresses sa
		JOIN attempts a ON a.id=sa.owner AND a.state IN('authorized','running','quiescing')
		JOIN execution_requests e ON e.id=a.execution_id
		JOIN coordination_scopes p ON p.id=e.project_scope_id
		LEFT JOIN coordination_scopes s ON s.id=e.task_scope_id
		WHERE sa.kind='attempt'`, nil, func(rows *sql.Rows) error {
		var vni int
		var address, project, task string
		if err := rows.Scan(&vni, &address, &project, &task); err != nil {
			return err
		}
		labels[fmt.Sprint(vni, " ", address)] = project + "/" + task
		return nil
	})
	if err != nil {
		return err
	}
	err = eachRow(ctx, tx, `SELECT vni,split_part(address,'/',1),owner FROM fabric_service_addresses WHERE kind='host'`, nil, func(rows *sql.Rows) error {
		var vni int
		var address, node string
		if err := rows.Scan(&vni, &address, &node); err != nil {
			return err
		}
		labels[fmt.Sprint(vni, " ", address)] = "host " + node
		return nil
	})
	if err != nil {
		return err
	}
	for _, f := range flows {
		if !service[f.VNI] {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO service_flows(vni,src,dst,port,node_id,src_label,dst_label,packets,bytes,first_seen,last_seen) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
			ON CONFLICT(vni,src,dst,port) DO UPDATE SET node_id=excluded.node_id,
				last_seen=CASE WHEN `+sameEnds+` AND service_flows.last_seen::timestamptz>excluded.last_seen::timestamptz THEN service_flows.last_seen ELSE excluded.last_seen END,
				packets=CASE WHEN `+sameEnds+` THEN service_flows.packets+excluded.packets ELSE excluded.packets END,
				bytes=CASE WHEN `+sameEnds+` THEN service_flows.bytes+excluded.bytes ELSE excluded.bytes END,
				first_seen=CASE WHEN `+sameEnds+` AND service_flows.first_seen::timestamptz<excluded.first_seen::timestamptz THEN service_flows.first_seen ELSE excluded.first_seen END,
				src_label=CASE WHEN excluded.src_label<>'' THEN excluded.src_label ELSE service_flows.src_label END,
				dst_label=CASE WHEN excluded.dst_label<>'' THEN excluded.dst_label ELSE service_flows.dst_label END`,
			f.VNI, f.Src, f.Dst, f.Port, nodeID, labels[fmt.Sprint(f.VNI, " ", f.Src)], labels[fmt.Sprint(f.VNI, " ", f.Dst)], f.Packets, f.Bytes, t); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) pruneFlowsTx(ctx context.Context, tx *sql.Tx) error {
	if last := s.flowsPruned.Load(); time.Since(time.Unix(0, last)) < time.Hour {
		return nil
	}
	s.flowsPruned.Store(time.Now().UnixNano())
	before := time.Now().Add(-serviceFlowsKept).UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `DELETE FROM service_flows WHERE last_seen::timestamptz<$1::timestamptz`, before); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM lan_flows WHERE last_seen::timestamptz<$1::timestamptz`, before)
	return err
}

const sameEnds = `(excluded.src_label='' OR service_flows.src_label='' OR excluded.src_label=service_flows.src_label) AND (excluded.dst_label='' OR service_flows.dst_label='' OR excluded.dst_label=service_flows.dst_label)`

func (s *Store) ListServiceFlows(ctx context.Context, since time.Time) ([]ServiceFlow, error) {
	out := []ServiceFlow{}
	err := eachRow(ctx, s.db, `SELECT vni,src,dst,port,node_id,src_label,dst_label,packets,bytes,first_seen,last_seen FROM service_flows
		WHERE last_seen::timestamptz>=$1::timestamptz ORDER BY packets DESC,vni,src,dst,port LIMIT 1000`, []any{since.UTC().Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var f ServiceFlow
		if err := rows.Scan(&f.VNI, &f.Src, &f.Dst, &f.Port, &f.NodeID, &f.SrcLabel, &f.DstLabel, &f.Packets, &f.Bytes, &f.First, &f.Last); err != nil {
			return err
		}
		out = append(out, f)
		return nil
	})
	return out, err
}

func flowEnd(address, label string) string {
	if label != "" {
		return label
	}
	return address
}

func (s *Store) servicePolicyAlert(ctx context.Context) (*ControlAlert, error) {
	recent := time.Now().Add(-serviceFlowsRecent)
	flows, err := s.ListServiceFlows(ctx, recent)
	if err != nil || len(flows) == 0 {
		return nil, err
	}
	var total int
	var first time.Time
	if err := s.db.QueryRowContext(ctx, `SELECT count(*),min(first_seen::timestamptz) FROM service_flows WHERE last_seen::timestamptz>=$1::timestamptz`, recent.UTC().Format(time.RFC3339Nano)).Scan(&total, &first); err != nil {
		return nil, err
	}
	since := first.UTC().Format(time.RFC3339Nano)
	var shown []string
	for i, f := range flows {
		if i < 5 {
			shown = append(shown, fmt.Sprintf("%s -> %s:%d (%d packets)", flowEnd(f.Src, f.SrcLabel), flowEnd(f.Dst, f.DstLabel), f.Port, f.Packets))
		}
	}
	more := ""
	if total > len(shown) {
		more = fmt.Sprintf("; %d more (kairo fabric flows)", total-len(shown))
	}
	return &ControlAlert{Kind: AlertServicePolicy, Subject: "service segment", Since: since,
		Message: fmt.Sprintf("%d flows on the service segment in the last day the policy would drop (same project, or a port's allow): %s%s", total, strings.Join(shown, ", "), more)}, nil
}
