package store

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/netip"
	"strconv"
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
		if err != nil || peer.Zone() != "" || !strings.HasPrefix(f.Attempt, "att_") || len(f.Attempt) > 64 || f.Direction != LANOut && f.Direction != LANIn ||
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
	recent := time.Now().Add(-serviceFlowsRecent).UTC().Format(time.RFC3339Nano)
	type use struct {
		direction, peer, projects, first string
		port                             int
	}
	var uses []use
	err := eachRow(ctx, s.db, `SELECT direction,peer,port,string_agg(DISTINCT split_part(label,'/',1),',' ORDER BY split_part(label,'/',1)),min(first_seen::timestamptz)::text FROM lan_flows
		GROUP BY direction,peer,port HAVING min(first_seen::timestamptz)>=$1::timestamptz ORDER BY sum(packets) DESC,direction,peer,port`, []any{recent}, func(rows *sql.Rows) error {
		var u use
		if err := rows.Scan(&u.direction, &u.peer, &u.port, &u.projects, &u.first); err != nil {
			return err
		}
		uses = append(uses, u)
		return nil
	})
	if err != nil || len(uses) == 0 {
		return nil, err
	}
	since := uses[0].first
	var shown []string
	for i, u := range uses {
		since = min(since, u.first)
		if i >= 5 {
			continue
		}
		peer := netipJoin(u.peer, u.port)
		if u.direction == LANOut {
			shown = append(shown, u.projects+" -> "+peer)
		} else {
			shown = append(shown, peer+" -> "+u.projects)
		}
	}
	more := ""
	if len(uses) > len(shown) {
		more = fmt.Sprintf("; %d more (kairo fabric flows)", len(uses)-len(shown))
	}
	return &ControlAlert{Kind: AlertLANTraffic, Subject: "lan", Since: since,
		Message: fmt.Sprintf("%d LAN peers and ports Attempts first used in the last day, which taking Attempts off the LAN bridge would cut: %s%s", len(uses), strings.Join(shown, ", "), more)}, nil
}

func netipJoin(peer string, port int) string {
	return net.JoinHostPort(peer, strconv.Itoa(port))
}
