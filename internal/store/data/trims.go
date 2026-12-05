package data

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const (
	trimInterval = time.Hour
	trimSoon     = 10 * time.Minute
	trimSoonFrom = int64(32) << 30
)

func requestTrimTx(ctx context.Context, tx *sql.Tx, nodeID string, bytes int64, t string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO node_trims(node_id,requested_at,requested_bytes,updated_at) VALUES($1,$2,$3,$4)
		ON CONFLICT(node_id) DO UPDATE SET requested_at=excluded.requested_at,requested_bytes=node_trims.requested_bytes+excluded.requested_bytes,updated_at=excluded.updated_at`,
		nodeID, t, max(bytes, 0), t)
	return err
}

type TrimOrder struct {
	NodeID         string `json:"node_id"`
	VMID           int    `json:"vmid"`
	RequestedBytes int64  `json:"requested_bytes"`
}

type TrimDone struct {
	NodeID  string `json:"node_id"`
	Problem string `json:"problem,omitempty"`
	Output  string `json:"output,omitempty"`
}

func controlledContainers(hosts []machine.Host, controllerNodeID string) map[string]int {
	for _, h := range hosts {
		if h.Controller == controllerNodeID {
			return h.Containers
		}
	}
	return nil
}

func (s *Store) TrimsToMake(ctx context.Context, controllerNodeID string) ([]TrimOrder, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	hosts, err := dbtx.DeclaredHosts(ctx, tx)
	if err != nil {
		return nil, err
	}
	containers := controlledContainers(hosts, controllerNodeID)
	out := []TrimOrder{}
	if len(containers) == 0 {
		return out, nil
	}
	nodes := make([]string, 0, len(containers))
	for node := range containers {
		nodes = append(nodes, node)
	}
	slices.Sort(nodes)
	now := time.Now().UTC()
	since, soon := now.Add(-trimInterval).Format(time.RFC3339Nano), now.Add(-trimSoon).Format(time.RFC3339Nano)
	err = dbtx.EachRow(ctx, tx, `SELECT node_id,requested_bytes FROM (SELECT *,(CASE WHEN requested_bytes>=$4 THEN $3 ELSE $2 END)::timestamptz AS due FROM node_trims) n
		WHERE node_id=ANY($1::text[]) AND requested_at IS NOT NULL
		AND (trimmed_at IS NULL OR ((requested_at)::timestamptz>(trimmed_at)::timestamptz AND (trimmed_at)::timestamptz<due))
		AND (ordered_at IS NULL OR (ordered_at)::timestamptz<($2)::timestamptz)
		AND (failed_at IS NULL OR (failed_at)::timestamptz<due) ORDER BY node_id`,
		[]any{nodes, since, soon, trimSoonFrom}, func(rows *sql.Rows) error {
			var o TrimOrder
			if err := rows.Scan(&o.NodeID, &o.RequestedBytes); err != nil {
				return err
			}
			o.VMID = containers[o.NodeID]
			out = append(out, o)
			return nil
		})
	if err != nil {
		return nil, err
	}
	t := dbtx.Now()
	for _, o := range out {
		if _, err = tx.ExecContext(ctx, `UPDATE node_trims SET ordered_at=$1,updated_at=$2 WHERE node_id=$3`, t, t, o.NodeID); err != nil {
			return nil, err
		}
	}
	return out, tx.Commit()
}

func (s *Store) RecordTrim(ctx context.Context, controllerNodeID string, done TrimDone) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	hosts, err := dbtx.DeclaredHosts(ctx, tx)
	if err != nil {
		return err
	}
	if _, ok := controlledContainers(hosts, controllerNodeID)[done.NodeID]; !ok {
		return fmt.Errorf("node %s is no container of the host node %s controls", done.NodeID, controllerNodeID)
	}
	if len(done.Output) > 4096 {
		done.Output = done.Output[:4096]
	}
	t := dbtx.Now()
	if done.Problem == "" {
		_, err = tx.ExecContext(ctx, `UPDATE node_trims SET trimmed_at=COALESCE(ordered_at,$1),
			requested_bytes=CASE WHEN ordered_at IS NOT NULL AND (requested_at)::timestamptz>(ordered_at)::timestamptz THEN requested_bytes ELSE 0 END,
			ordered_at=NULL,failed_at=NULL,problem=NULL,output=$2,updated_at=$3 WHERE node_id=$4`, t, dbtx.Nullable(done.Output), t, done.NodeID)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE node_trims SET ordered_at=NULL,failed_at=$1,problem=$2,output=$3,updated_at=$4 WHERE node_id=$5`,
			t, done.Problem, dbtx.Nullable(done.Output), t, done.NodeID)
	}
	if err != nil {
		return err
	}
	event := "node_trimmed"
	if done.Problem != "" {
		event = "node_trim_failed"
	}
	if err = dbtx.AppendEvent(ctx, tx, event, nil, "node", done.NodeID, nil, map[string]any{"controller": controllerNodeID, "problem": done.Problem, "output": done.Output}); err != nil {
		return err
	}
	return tx.Commit()
}
