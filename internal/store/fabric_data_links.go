package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	AlertDataLink       = "data_link"
	maxFabricDataLinks  = 16
	dataLinkSettle      = 2 * time.Minute
	DataLinkKindNetdev  = "netdev"
	smallestDataLinkMTU = 1280
)

type FabricDataLinkEnd struct {
	Peer      string `json:"peer"`
	Interface string `json:"interface"`
	Kind      string `json:"kind"`
	Present   bool   `json:"present"`
	Up        bool   `json:"up"`
	MTU       int    `json:"mtu,omitempty"`
	MaxMTU    int    `json:"max_mtu,omitempty"`
	SpeedMbps int64  `json:"speed_mbps,omitempty"`
	MAC       string `json:"mac,omitempty"`
	FixedMTU  bool   `json:"fixed_mtu,omitempty"`
}

type FabricDataLink struct {
	Peer   string             `json:"peer"`
	Local  FabricDataLinkEnd  `json:"local"`
	Remote *FabricDataLinkEnd `json:"remote,omitempty"`
	MTU    int                `json:"mtu,omitempty"`
}

type FabricDataLinkRow struct {
	NodeID string `json:"node_id"`
	FabricDataLinkEnd
	UpdatedAt string `json:"updated_at"`
}

func checkFabricDataLinks(nodeID string, links []FabricDataLinkEnd) error {
	if len(links) > maxFabricDataLinks {
		return fmt.Errorf("%w: %d data links, at most %d", ErrFabric, len(links), maxFabricDataLinks)
	}
	seen := map[string]bool{}
	for _, l := range links {
		switch {
		case l.Peer == "" || len(l.Peer) > 128 || l.Peer == nodeID:
			return fmt.Errorf("%w: a data link's peer %q", ErrFabric, l.Peer)
		case seen[l.Peer]:
			return fmt.Errorf("%w: two data links to %s", ErrFabric, l.Peer)
		case l.Interface == "" || len(l.Interface) > 1024:
			return fmt.Errorf("%w: the data link to %s has no interface, or one of a name too long", ErrFabric, l.Peer)
		case l.Kind != DataLinkKindNetdev:
			return fmt.Errorf("%w: the data link to %s is of kind %q, not %s", ErrFabric, l.Peer, l.Kind, DataLinkKindNetdev)
		case l.MTU < 0 || l.MTU > 1<<20 || l.MaxMTU < 0 || l.MaxMTU > 1<<20 || l.SpeedMbps < 0 || len(l.MAC) > 64:
			return fmt.Errorf("%w: the data link to %s: MTU %d, largest %d, %d Mb/s, MAC of %d bytes", ErrFabric, l.Peer, l.MTU, l.MaxMTU, l.SpeedMbps, len(l.MAC))
		}
		seen[l.Peer] = true
	}
	return nil
}

func (e FabricDataLinkEnd) largestMTU() int {
	if e.FixedMTU || e.MaxMTU <= 0 {
		return e.MTU
	}
	return e.MaxMTU
}

func agreedDataLinkMTU(a, b FabricDataLinkEnd) int {
	if !a.Present || !a.Up || !b.Present || !b.Up {
		return 0
	}
	if m := min(a.largestMTU(), b.largestMTU()); m >= smallestDataLinkMTU {
		return m
	}
	return 0
}

func recordFabricDataLinksTx(ctx context.Context, tx *sql.Tx, nodeID string, links []FabricDataLinkEnd, t string) error {
	had := map[string]string{}
	if err := eachRow(ctx, tx, `SELECT peer,facts_json FROM fabric_data_links WHERE node_id=$1`, []any{nodeID}, func(rows *sql.Rows) error {
		var peer, facts string
		if err := rows.Scan(&peer, &facts); err != nil {
			return err
		}
		had[peer] = facts
		return nil
	}); err != nil {
		return err
	}
	for _, l := range links {
		facts, err := json.Marshal(l)
		if err != nil {
			return err
		}
		was, found := had[l.Peer]
		delete(had, l.Peer)
		if found && was == string(facts) {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_data_links(node_id,peer,facts_json,updated_at) VALUES($1,$2,$3,$4)
			ON CONFLICT(node_id,peer) DO UPDATE SET facts_json=EXCLUDED.facts_json,updated_at=EXCLUDED.updated_at`, nodeID, l.Peer, string(facts), t); err != nil {
			return err
		}
	}
	for peer := range had {
		if _, err := tx.ExecContext(ctx, `DELETE FROM fabric_data_links WHERE node_id=$1 AND peer=$2`, nodeID, peer); err != nil {
			return err
		}
	}
	return nil
}

func fabricDataLinksViewTx(ctx context.Context, tx *sql.Tx, nodeID string, links []FabricDataLinkEnd) ([]FabricDataLink, error) {
	var out []FabricDataLink
	for _, l := range links {
		d := FabricDataLink{Peer: l.Peer, Local: l}
		var facts string
		var live bool
		err := tx.QueryRowContext(ctx, `SELECT f.facts_json,`+liveNodeCondition(3, 4)+` FROM fabric_data_links f JOIN nodes n ON n.id=f.node_id WHERE f.node_id=$1 AND f.peer=$2 AND n.enabled`,
			append([]any{l.Peer, nodeID}, liveNodeArgs()...)...).Scan(&facts, &live)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return nil, err
		default:
			var remote FabricDataLinkEnd
			if json.Unmarshal([]byte(facts), &remote) == nil {
				d.Remote = &remote
				if live {
					d.MTU = agreedDataLinkMTU(l, remote)
				}
			}
		}
		out = append(out, d)
	}
	return out, nil
}

func (s *Store) FabricDataLinks(ctx context.Context) ([]FabricDataLinkRow, error) {
	out := []FabricDataLinkRow{}
	err := eachRow(ctx, s.db, `SELECT f.node_id,f.facts_json,f.updated_at FROM fabric_data_links f JOIN nodes n ON n.id=f.node_id WHERE n.enabled ORDER BY f.node_id,f.peer`, nil, func(rows *sql.Rows) error {
		var r FabricDataLinkRow
		var facts string
		if err := rows.Scan(&r.NodeID, &facts, &r.UpdatedAt); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(facts), &r.FabricDataLinkEnd); err != nil {
			return fmt.Errorf("data link %s to %s: %w", r.NodeID, r.Peer, err)
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

func (s *Store) fabricDataLinkAlerts(ctx context.Context) ([]ControlAlert, error) {
	rows, err := s.FabricDataLinks(ctx)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	onFabric := map[string]bool{}
	if err := eachRow(ctx, s.db, `SELECT f.node_id FROM fabric_nodes f JOIN nodes n ON n.id=f.node_id WHERE n.enabled`, nil, func(r *sql.Rows) error {
		var id string
		if err := r.Scan(&id); err != nil {
			return err
		}
		onFabric[id] = true
		return nil
	}); err != nil {
		return nil, err
	}
	live, err := liveNodes(ctx, s.db)
	if err != nil {
		return nil, err
	}
	ends := map[[2]string]FabricDataLinkRow{}
	for _, r := range rows {
		ends[[2]string{r.NodeID, r.Peer}] = r
	}
	settled := time.Now().UTC().Add(-dataLinkSettle)
	var out []ControlAlert
	for _, a := range rows {
		b, found := ends[[2]string{a.Peer, a.NodeID}]
		if !found {
			if onFabric[a.Peer] && live[a.Peer] {
				out = append(out, ControlAlert{Kind: AlertDataLink, Subject: a.NodeID + "-" + a.Peer, NodeID: a.Peer, Since: laterStamp(a.UpdatedAt, formatInstant(s.started, time.UTC)),
					Message: fmt.Sprintf("node %s declares a data link to %s (interface %s), but %s declares none back: give %s's agent.toml [[data_links]] peer = %q, or replace its agent, which predates the links' report", a.NodeID, a.Peer, a.Interface, a.Peer, a.Peer, a.NodeID)})
			}
			continue
		}
		if a.NodeID > b.NodeID || !live[a.NodeID] || !live[b.NodeID] || !a.Present || !a.Up || !b.Present || !b.Up || a.MTU == b.MTU || changedSince(a.UpdatedAt, settled) || changedSince(b.UpdatedAt, settled) {
			continue
		}
		want := agreedDataLinkMTU(a.FabricDataLinkEnd, b.FabricDataLinkEnd)
		alert := ControlAlert{Kind: AlertDataLink, Subject: a.NodeID + "-" + b.NodeID, NodeID: a.NodeID, Since: laterStamp(a.UpdatedAt, b.UpdatedAt)}
		if a.MTU == want && b.MTU != want {
			alert.NodeID = b.NodeID
		}
		said := fmt.Sprintf("the data link between %s and %s carries frames of %d bytes from %s (%s) and %d from %s (%s)", a.NodeID, b.NodeID, a.MTU, a.NodeID, a.Interface, b.MTU, b.NodeID, b.Interface)
		if want == 0 {
			alert.Message = fmt.Sprintf("%s; the most both allow is less than IPv6's least, %d, so the agents leave both as they are: set both ends alike by hand", said, smallestDataLinkMTU)
		} else {
			alert.Message = fmt.Sprintf("%s; the agents set each end to %d, the most both allow, and did not here: %s", said, want, mtuUnchangedBy(a, b, want))
		}
		out = append(out, alert)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Subject < out[j].Subject })
	return out, nil
}

func changedSince(stamp string, at time.Time) bool {
	t, err := time.Parse(time.RFC3339Nano, stamp)
	return err != nil || t.After(at)
}

func laterStamp(a, b string) string {
	ta, errA := time.Parse(time.RFC3339Nano, a)
	tb, errB := time.Parse(time.RFC3339Nano, b)
	if errA != nil || errB == nil && tb.After(ta) {
		return b
	}
	return a
}

func mtuUnchangedBy(a, b FabricDataLinkRow, want int) string {
	var stuck []string
	for _, e := range []FabricDataLinkRow{a, b} {
		if e.MTU == want {
			continue
		}
		if e.FixedMTU {
			stuck = append(stuck, fmt.Sprintf("%s's agent cannot change %s's MTU (run as an administrator: netsh interface ipv6 set subinterface %q mtu=%d store=persistent)", e.NodeID, e.Interface, e.Interface, want))
		} else {
			stuck = append(stuck, fmt.Sprintf("%s's agent did not set %s's MTU (its log says why)", e.NodeID, e.Interface))
		}
	}
	return strings.Join(stuck, "; ")
}
