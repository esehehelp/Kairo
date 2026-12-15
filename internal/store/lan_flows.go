package store

import (
	"context"
	"database/sql"
	"fmt"
	"net/netip"
	"strings"
	"time"
)

type LANFlow struct {
	Attempt   string `json:"attempt_id"`
	Direction string `json:"direction"`
	Peer      string `json:"peer"`
	Port      int    `json:"port"`
	Packets   int64  `json:"packets"`
	Bytes     int64  `json:"bytes"`
	NodeID    string `json:"node_id,omitempty"`
	Label     string `json:"label,omitempty"`
	First     string `json:"first_seen,omitempty"`
	Last      string `json:"last_seen,omitempty"`
}

const (
	AlertLANTraffic = "lan_traffic"
	LANOut          = "out"
	LANIn           = "in"
)

func usableLANFlows(flows []LANFlow) []LANFlow {
	var out []LANFlow
	for _, f := range flows {
		peer, err := netip.ParseAddr(f.Peer)
		if err != nil || !peer.Is4() || !strings.HasPrefix(f.Attempt, "att_") || len(f.Attempt) > 64 || f.Direction != LANOut && f.Direction != LANIn ||
			f.Port < 0 || f.Port > 65535 || f.Packets < 0 || f.Bytes < 0 {
			continue
		}
		out = append(out, f)
		if len(out) == serviceFlowsMax {
			break
		}
	}
	return out
}

func recordLANFlowsTx(ctx context.Context, tx *sql.Tx, nodeID string, flows []LANFlow, t string) error {
	flows = usableLANFlows(flows)
	labels := map[string]string{}
	for _, f := range flows {
		label, ok := labels[f.Attempt]
		if !ok {
			err := tx.QueryRowContext(ctx, `SELECT p.external_key||'/'||COALESCE(s.external_key,'') FROM attempts a JOIN execution_requests e ON e.id=a.execution_id
				JOIN coordination_scopes p ON p.id=e.project_scope_id LEFT JOIN coordination_scopes s ON s.id=e.task_scope_id
				JOIN executors x ON x.id=a.executor_id AND x.node_id=$2 WHERE a.id=$1`, f.Attempt, nodeID).Scan(&label)
			if err != nil && err != sql.ErrNoRows {
				return err
			}
			labels[f.Attempt] = label
		}
		if label == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lan_flows(attempt_id,direction,peer,port,node_id,label,packets,bytes,first_seen,last_seen) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
			ON CONFLICT(attempt_id,direction,peer,port) DO UPDATE SET packets=lan_flows.packets+excluded.packets,bytes=lan_flows.bytes+excluded.bytes,last_seen=excluded.last_seen,node_id=excluded.node_id`,
			f.Attempt, f.Direction, f.Peer, f.Port, nodeID, label, f.Packets, f.Bytes, t); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ListLANFlows(ctx context.Context, since time.Time) ([]LANFlow, error) {
	out := []LANFlow{}
	err := eachRow(ctx, s.db, `SELECT attempt_id,direction,peer,port,node_id,label,packets,bytes,first_seen,last_seen FROM lan_flows
		WHERE last_seen::timestamptz>=$1::timestamptz ORDER BY packets DESC,attempt_id,direction,peer,port LIMIT 1000`, []any{since.UTC().Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var f LANFlow
		if err := rows.Scan(&f.Attempt, &f.Direction, &f.Peer, &f.Port, &f.NodeID, &f.Label, &f.Packets, &f.Bytes, &f.First, &f.Last); err != nil {
			return err
		}
		out = append(out, f)
		return nil
	})
	return out, err
}

func (s *Store) lanTrafficAlert(ctx context.Context) (*ControlAlert, error) {
	recent := time.Now().Add(-serviceFlowsRecent)
	flows, err := s.ListLANFlows(ctx, recent)
	if err != nil || len(flows) == 0 {
		return nil, err
	}
	total := len(flows)
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM lan_flows WHERE last_seen::timestamptz>=$1::timestamptz`, recent.UTC().Format(time.RFC3339Nano)).Scan(&total); err != nil {
		return nil, err
	}
	since := flows[0].First
	var shown []string
	for i, f := range flows {
		if f.First < since {
			since = f.First
		}
		if i >= 5 {
			continue
		}
		if f.Direction == LANOut {
			shown = append(shown, fmt.Sprintf("%s -> %s:%d", f.Label, f.Peer, f.Port))
		} else {
			shown = append(shown, fmt.Sprintf("%s -> %s:%d", f.Peer, f.Label, f.Port))
		}
	}
	more := ""
	if total > len(shown) {
		more = fmt.Sprintf("; %d more (kairo fabric flows)", total-len(shown))
	}
	return &ControlAlert{Kind: AlertLANTraffic, Subject: "lan", Since: since,
		Message: fmt.Sprintf("%d connections between Attempts and the LAN in the last day, which taking Attempts off the LAN bridge would cut: %s%s", total, strings.Join(shown, ", "), more)}, nil
}
