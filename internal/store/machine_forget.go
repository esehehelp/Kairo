package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

type MachineForgetRequest struct {
	Node    string   `json:"node"`
	GPUs    []string `json:"gpus,omitempty"`
	Stores  []string `json:"stores,omitempty"`
	All     bool     `json:"all,omitempty"`
	Confirm bool     `json:"confirm,omitempty"`
}

type MachineForgetResult struct {
	MachineApplyResult
	Node      string   `json:"node"`
	GPUs      []string `json:"gpus"`
	Stores    []string `json:"stores"`
	DataLeft  []string `json:"data_left"`
	Central   bool     `json:"central"`
	Forgotten bool     `json:"forgotten"`
}

var ErrMachineForgetRefused = errors.New("node's declaration not forgotten")

func (s *Store) ForgetMachine(ctx context.Context, req MachineForgetRequest, actor string) (MachineForgetResult, error) {
	out := MachineForgetResult{Node: req.Node, GPUs: []string{}, Stores: []string{}, DataLeft: []string{}}
	switch {
	case req.Node == "":
		return out, fmt.Errorf("%w: name the node", ErrMachineForgetRefused)
	case req.All && (len(req.GPUs) > 0 || len(req.Stores) > 0):
		return out, fmt.Errorf("%w: --all forgets everything the node declares; name no GPU or store with it", ErrMachineForgetRefused)
	case !req.All && len(req.GPUs) == 0 && len(req.Stores) == 0:
		return out, fmt.Errorf("%w: name the GPUs or stores to forget, or forget all the node declares", ErrMachineForgetRefused)
	}
	if actor == "" {
		actor = "an operator"
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var enabled bool
	err = tx.QueryRowContext(ctx, `SELECT enabled FROM nodes WHERE id=$1`, req.Node).Scan(&enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return out, fmt.Errorf("%w: node %s", ErrNotFound, req.Node)
	}
	if err != nil {
		return out, err
	}
	var seen sql.NullString
	var fenced bool
	if err = tx.QueryRowContext(ctx, `SELECT MAX(last_seen_at),EXISTS(SELECT 1 FROM coordination_events e WHERE e.event_type='node_fenced' AND e.aggregate_id=$1
		AND e.created_at::timestamptz>=COALESCE((SELECT MAX(x.last_seen_at) FROM executors x WHERE x.node_id=$1),'-infinity')::timestamptz)
		FROM executors WHERE node_id=$1`, req.Node).Scan(&seen, &fenced); err != nil {
		return out, err
	}
	if seen.Valid {
		if at, err := time.Parse(time.RFC3339Nano, seen.String); err == nil && time.Since(at) < executorLiveWindow {
			return out, fmt.Errorf("%w: an executor of node %s polled %s ago: what a live node declares is its own to change", ErrMachineForgetRefused, req.Node, time.Since(at).Round(time.Second))
		}
	}
	if enabled && !fenced {
		return out, fmt.Errorf("%w: node %s is neither disabled nor fenced since its agent was last heard from (kairo node retire %s fences and disables it)", ErrMachineForgetRefused, req.Node, req.Node)
	}
	current, err := currentSpecTx(ctx, tx)
	if err != nil {
		return out, err
	}
	part, err := current.Part(req.Node)
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrMachineForgetRefused, err)
	}
	next := machine.Declaration{GPUs: []string{}, Stores: []machine.Store{}}
	if req.All {
		out.GPUs = append(out.GPUs, part.GPUs...)
		for _, st := range part.Stores {
			out.Stores = append(out.Stores, st.ID)
		}
	} else {
		var unknown []string
		for _, uuid := range req.GPUs {
			if !slices.Contains(part.GPUs, uuid) {
				unknown = append(unknown, "GPU "+uuid)
			}
		}
		for _, id := range req.Stores {
			if !slices.ContainsFunc(part.Stores, func(st machine.Store) bool { return st.ID == id }) {
				unknown = append(unknown, "store "+id)
			}
		}
		if len(unknown) > 0 {
			return out, fmt.Errorf("%w: node %s declares no %s", ErrMachineForgetRefused, req.Node, strings.Join(unknown, ", "))
		}
		next.Host = part.Host
		for _, uuid := range part.GPUs {
			if slices.Contains(req.GPUs, uuid) {
				out.GPUs = append(out.GPUs, uuid)
			} else {
				next.GPUs = append(next.GPUs, uuid)
			}
		}
		for _, st := range part.Stores {
			if slices.Contains(req.Stores, st.ID) {
				out.Stores = append(out.Stores, st.ID)
			} else {
				next.Stores = append(next.Stores, st)
			}
		}
	}
	var busy []string
	letGo := map[string]bool{}
	for _, id := range out.Stores {
		letGo[id] = true
		users, err := data.StoreUsersTx(ctx, tx, id)
		if err != nil {
			return out, err
		}
		if len(users) > 0 {
			busy = append(busy, fmt.Sprintf("%s (used by %s)", id, data.NamedUpTo(users)))
		}
	}
	if len(busy) > 0 {
		return out, fmt.Errorf("%w: a store to forget is in use: %s (kairo node retire releases the leases of a dead node)", ErrMachineConflict, strings.Join(busy, "; "))
	}
	merged, err := current.WithPart(req.Node, next)
	if err == nil {
		err = merged.Validate()
	}
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrMachineForgetRefused, err)
	}
	result, _, err := applyMachinesTx(ctx, tx, merged, map[string]bool{req.Node: true}, letGo, !req.Confirm, false)
	if err != nil {
		return out, err
	}
	out.MachineApplyResult = result
	for _, id := range out.Stores {
		held, err := data.StoreHasRecordsTx(ctx, tx, id)
		if err != nil {
			return out, err
		}
		if held {
			out.DataLeft = append(out.DataLeft, id)
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM node_declarations WHERE node_id=$1)`, req.Node).Scan(&out.Central); err != nil {
		return out, err
	}
	if !req.Confirm {
		return out, nil
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM node_declarations WHERE node_id=$1`, req.Node); err != nil {
		return out, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "node_declaration_forgotten", nil, "node", req.Node, nil, map[string]any{
		"actor": actor, "all": req.All, "gpus": out.GPUs, "stores": out.Stores, "data_left": out.DataLeft, "central": out.Central}); err != nil {
		return out, err
	}
	out.Forgotten = true
	return out, tx.Commit()
}
