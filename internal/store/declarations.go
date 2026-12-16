package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
)

type NodeDeclaration struct {
	NodeID          string               `json:"node_id"`
	Declaration     *machine.Declaration `json:"declaration,omitempty"`
	DeclarationHash string               `json:"declaration_hash,omitempty"`
	FileHash        string               `json:"file_hash"`
	ReadError       string               `json:"read_error,omitempty"`
	ReceivedAt      string               `json:"received_at"`
	AppliedHash     string               `json:"applied_hash,omitempty"`
	AppliedAt       string               `json:"applied_at,omitempty"`
	Problem         string               `json:"problem,omitempty"`
	CheckedAt       string               `json:"checked_at,omitempty"`
}

type DeclareResult struct {
	MachineApplyResult
	Applied   bool   `json:"applied"`
	Problem   string `json:"problem,omitempty"`
	ReadError string `json:"read_error,omitempty"`
	Withdrawn bool   `json:"withdrawn,omitempty"`
}

const declarationMissing = machine.DeclarationFile + " is missing: the declaration last read stays (a node that declares itself is not handed back to machine apply by removing its file)"

func (s *Store) WithdrawNode(ctx context.Context, nodeID string) (DeclareResult, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return DeclareResult{}, err
	}
	defer tx.Rollback()
	var applied, problem sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT applied_hash,problem FROM node_declarations WHERE node_id=$1`, nodeID).Scan(&applied, &problem)
	if errors.Is(err, sql.ErrNoRows) {
		return DeclareResult{}, nil
	}
	if err != nil {
		return DeclareResult{}, err
	}
	if !applied.Valid {
		if _, err = tx.ExecContext(ctx, `DELETE FROM node_declarations WHERE node_id=$1`, nodeID); err != nil {
			return DeclareResult{}, err
		}
		return DeclareResult{Withdrawn: true}, tx.Commit()
	}
	if _, err = tx.ExecContext(ctx, `UPDATE node_declarations SET file_hash='missing',read_error=$2,received_at=$3 WHERE node_id=$1`, nodeID, declarationMissing, now()); err != nil {
		return DeclareResult{}, err
	}
	return DeclareResult{Applied: !problem.Valid, Problem: problem.String, ReadError: declarationMissing}, tx.Commit()
}

func (s *Store) NodePart(ctx context.Context, nodeID string) (machine.Declaration, error) {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return machine.Declaration{}, err
	}
	defer tx.Rollback()
	var known int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE id=$1`, nodeID).Scan(&known); err != nil {
		return machine.Declaration{}, err
	}
	if known == 0 {
		return machine.Declaration{}, fmt.Errorf("%w: node %s (a node is known once its agent has registered)", ErrNotFound, nodeID)
	}
	current, err := currentSpecTx(ctx, tx)
	if err != nil {
		return machine.Declaration{}, err
	}
	return current.Part(nodeID)
}

type DeclarationOutcome struct {
	NodeID  string
	Applied bool
	Problem string
	Changed bool
}

func (s *Store) DeclareNode(ctx context.Context, nodeID string, d *machine.Declaration, fileHash, readError string, dryRun bool) (DeclareResult, error) {
	if fileHash == "" {
		return DeclareResult{}, errors.New("hash is required: the hash of the host's declaration file as read")
	}
	if readError != "" {
		d = nil
	}
	if d != nil {
		parsed, err := d.Of(nodeID)
		if err != nil {
			readError, d = err.Error(), nil
		} else {
			d = &parsed
		}
	}
	if d == nil && readError == "" {
		return DeclareResult{}, errors.New("a declaration, or why it could not be read, is required")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return DeclareResult{}, err
	}
	defer tx.Rollback()
	var known int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE id=$1`, nodeID).Scan(&known); err != nil {
		return DeclareResult{}, err
	}
	if known == 0 {
		return DeclareResult{}, fmt.Errorf("%w: node %s (a node is known once its agent has registered)", ErrNotFound, nodeID)
	}
	var body, declared any
	if d != nil {
		raw, err := json.Marshal(d)
		if err != nil {
			return DeclareResult{}, err
		}
		body, declared = string(raw), fileHash
	}
	t := now()
	if _, err = tx.ExecContext(ctx, `INSERT INTO node_declarations(node_id,declaration_json,declaration_hash,file_hash,read_error,received_at) VALUES($1,$2,$3,$4,$5,$6)
		ON CONFLICT(node_id) DO UPDATE SET declaration_json=COALESCE(excluded.declaration_json,node_declarations.declaration_json),
		declaration_hash=COALESCE(excluded.declaration_hash,node_declarations.declaration_hash),
		file_hash=excluded.file_hash,read_error=excluded.read_error,received_at=excluded.received_at`,
		nodeID, body, declared, fileHash, dbtx.Nullable(readError), t); err != nil {
		return DeclareResult{}, err
	}
	result := DeclareResult{ReadError: readError}
	if result.Applied, result.MachineApplyResult, result.Problem, err = reconcileDeclarationTx(ctx, tx, nodeID, dryRun, t); err != nil {
		return DeclareResult{}, err
	}
	if dryRun {
		return result, nil
	}
	return result, tx.Commit()
}

func (s *Store) ApplyPendingDeclarations(ctx context.Context) ([]DeclarationOutcome, error) {
	var nodes []string
	if err := dbtx.EachRow(ctx, s.db, `SELECT node_id FROM node_declarations WHERE declaration_json IS NOT NULL
		AND (applied_hash IS DISTINCT FROM declaration_hash OR problem IS NOT NULL) ORDER BY node_id`, nil, func(rows *sql.Rows) error {
		var node string
		if err := rows.Scan(&node); err != nil {
			return err
		}
		nodes = append(nodes, node)
		return nil
	}); err != nil {
		return nil, err
	}
	out := make([]DeclarationOutcome, 0, len(nodes))
	var failed []error
	for _, node := range nodes {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		outcome, err := s.retryDeclaration(ctx, node)
		if err != nil {
			failed = append(failed, fmt.Errorf("node %s: %w", node, err))
			continue
		}
		out = append(out, outcome)
	}
	return out, errors.Join(failed...)
}

func (s *Store) retryDeclaration(ctx context.Context, nodeID string) (DeclarationOutcome, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return DeclarationOutcome{}, err
	}
	defer tx.Rollback()
	var before sql.NullString
	if err = tx.QueryRowContext(ctx, `SELECT problem FROM node_declarations WHERE node_id=$1`, nodeID).Scan(&before); err != nil {
		return DeclarationOutcome{}, err
	}
	applied, _, problem, err := reconcileDeclarationTx(ctx, tx, nodeID, false, now())
	if err != nil {
		return DeclarationOutcome{}, err
	}
	outcome := DeclarationOutcome{NodeID: nodeID, Applied: applied, Problem: problem, Changed: applied || problem != before.String}
	return outcome, tx.Commit()
}

func reconcileDeclarationTx(ctx context.Context, tx *sql.Tx, nodeID string, dryRun bool, t string) (bool, MachineApplyResult, string, error) {
	var body sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT declaration_json FROM node_declarations WHERE node_id=$1`, nodeID).Scan(&body); err != nil {
		return false, MachineApplyResult{}, "", err
	}
	if !body.Valid {
		return false, MachineApplyResult{DryRun: dryRun}, "", nil
	}
	var d machine.Declaration
	if err := json.Unmarshal([]byte(body.String), &d); err != nil {
		return false, MachineApplyResult{}, "", fmt.Errorf("stored declaration of node %s: %w", nodeID, err)
	}
	result, problem, leaving, err := applyDeclarationTx(ctx, tx, nodeID, d, dryRun, t)
	if err != nil || dryRun {
		return err == nil && problem == "", result, problem, err
	}
	switch {
	case problem == "":
		_, err = tx.ExecContext(ctx, `UPDATE node_declarations SET applied_hash=declaration_hash,applied_at=$2,problem=NULL,checked_at=$2 WHERE node_id=$1`, nodeID, t)
	case leaving:
		_, err = tx.ExecContext(ctx, `UPDATE node_declarations SET applied_hash=declaration_hash,applied_at=$3,problem=$2,checked_at=$3 WHERE node_id=$1`, nodeID, problem, t)
	default:
		_, err = tx.ExecContext(ctx, `UPDATE node_declarations SET problem=$2,checked_at=$3 WHERE node_id=$1`, nodeID, problem, t)
	}
	return err == nil && problem == "", result, problem, err
}

func applyDeclarationTx(ctx context.Context, tx *sql.Tx, nodeID string, d machine.Declaration, dryRun bool, t string) (MachineApplyResult, string, bool, error) {
	refused := MachineApplyResult{Changes: []MachineChange{}, DryRun: dryRun}
	current, err := currentSpecTx(ctx, tx)
	if err != nil {
		return refused, "", false, err
	}
	if err = current.HeldElsewhere(nodeID, d); err != nil {
		return refused, err.Error(), false, nil
	}
	letGo := map[string]bool{}
	for _, id := range d.LetGo {
		letGo[id] = true
	}
	scope := map[string]bool{nodeID: true}
	apply := func(d machine.Declaration) (MachineApplyResult, error, error) {
		merged, err := current.WithPart(nodeID, d)
		if err == nil {
			err = merged.Validate()
		}
		if err != nil {
			return refused, err, nil
		}
		result, _, err := applyMachinesTx(ctx, tx, merged, scope, letGo, dryRun, false)
		var writing machineWriteError
		switch {
		case err == nil:
			return result, nil, nil
		case errors.As(err, &writing) || dbtx.Infrastructure(err):
			return refused, nil, err
		}
		return refused, err, nil
	}
	result, refusal, err := apply(d)
	if err != nil {
		return refused, "", false, err
	}
	if refusal == nil {
		return result, "", false, markLeavingTx(ctx, tx, nodeID, d.GPUs, nil, dryRun, t)
	}
	if !errors.Is(refusal, ErrMachineConflict) {
		return refused, refusal.Error(), false, nil
	}
	held, gpus, waiting, err := heldByWorkTx(ctx, tx, current, nodeID, d)
	if err != nil || len(waiting) == 0 {
		return refused, refusal.Error(), false, err
	}
	result, partialRefusal, err := apply(held)
	if err != nil {
		return refused, "", false, err
	}
	if partialRefusal != nil {
		return refused, refusal.Error(), false, nil
	}
	if err = markLeavingTx(ctx, tx, nodeID, d.GPUs, gpus, dryRun, t); err != nil {
		return refused, "", false, err
	}
	return result, fmt.Sprintf("waiting for the work on %s to end: nothing new is placed on them, and they go once it has", strings.Join(waiting, "; ")), true, nil
}

func heldByWorkTx(ctx context.Context, tx *sql.Tx, current machine.Spec, nodeID string, d machine.Declaration) (machine.Declaration, []string, []string, error) {
	was, err := current.Part(nodeID)
	if err != nil {
		return d, nil, nil, nil
	}
	held := machine.Declaration{GPUs: slices.Clone(d.GPUs), Host: d.Host, Stores: d.Stores, LetGo: d.LetGo}
	var gpus, waiting []string
	for _, uuid := range was.GPUs {
		if slices.Contains(d.GPUs, uuid) {
			continue
		}
		var leased int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_instances r JOIN lease_items li ON li.resource_id=r.id JOIN leases l ON l.id=li.lease_id
			WHERE r.kind='gpu' AND r.stable_identity=$1 AND r.node_id=$2 AND l.state IN`+dbtx.LiveLeaseStates, uuid, nodeID).Scan(&leased); err != nil {
			return d, nil, nil, err
		}
		if leased != 0 {
			held.GPUs = append(held.GPUs, uuid)
			gpus = append(gpus, uuid)
			waiting = append(waiting, uuid+" (leased)")
		}
	}
	return held, gpus, waiting, nil
}

func markLeavingTx(ctx context.Context, tx *sql.Tx, nodeID string, declared, leaving []string, dryRun bool, t string) error {
	if dryRun {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE machine_gpus SET leaving_at=NULL WHERE node_id=$1 AND uuid=ANY($2::text[]) AND leaving_at IS NOT NULL`, nodeID, append([]string{}, declared...)); err != nil {
		return err
	}
	if len(leaving) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE machine_gpus SET leaving_at=$3 WHERE node_id=$1 AND uuid=ANY($2::text[]) AND leaving_at IS NULL`, nodeID, leaving, t)
	return err
}

func currentSpecTx(ctx context.Context, q queryer) (machine.Spec, error) {
	spec, err := declaredSpec(ctx, q)
	if err != nil {
		return spec, err
	}
	spec.Stores, err = data.DeclaredStores(ctx, q)
	return spec, err
}

func keepSelfDeclaredTx(ctx context.Context, tx *sql.Tx, spec machine.Spec) (machine.Spec, []string, []string, error) {
	var nodes, pending []string
	if err := dbtx.EachRow(ctx, tx, `SELECT node_id,applied_hash IS NOT NULL FROM node_declarations WHERE applied_hash IS NOT NULL OR declaration_json IS NOT NULL ORDER BY node_id`, nil, func(rows *sql.Rows) error {
		var node string
		var owned bool
		if err := rows.Scan(&node, &owned); err != nil {
			return err
		}
		if owned {
			nodes = append(nodes, node)
		} else {
			pending = append(pending, node)
		}
		return nil
	}); err != nil || len(nodes) == 0 {
		return spec, nil, pending, err
	}
	current, err := currentSpecTx(ctx, tx)
	if err != nil {
		return spec, nil, pending, err
	}
	var differing []string
	for _, node := range nodes {
		kept, err := current.Part(node)
		if err != nil {
			return spec, nil, pending, err
		}
		given, err := spec.Part(node)
		if err != nil {
			return spec, nil, pending, err
		}
		if !machine.SamePart(kept, given) {
			differing = append(differing, node)
		}
		if spec, err = spec.WithPart(node, kept); err != nil {
			return spec, nil, pending, err
		}
	}
	if err = spec.Validate(); err != nil {
		return spec, nil, pending, fmt.Errorf("with the declarations of the nodes that declare themselves kept: %w", err)
	}
	return spec, differing, pending, nil
}

func declarationsOf(ctx context.Context, q queryer) ([]NodeDeclaration, error) {
	out := []NodeDeclaration{}
	err := dbtx.EachRow(ctx, q, `SELECT node_id,declaration_json,COALESCE(declaration_hash,''),file_hash,COALESCE(read_error,''),received_at,
		COALESCE(applied_hash,''),COALESCE(applied_at,''),COALESCE(problem,''),COALESCE(checked_at,'') FROM node_declarations ORDER BY node_id`, nil, func(rows *sql.Rows) error {
		var d NodeDeclaration
		var body sql.NullString
		if err := rows.Scan(&d.NodeID, &body, &d.DeclarationHash, &d.FileHash, &d.ReadError, &d.ReceivedAt, &d.AppliedHash, &d.AppliedAt, &d.Problem, &d.CheckedAt); err != nil {
			return err
		}
		if body.Valid {
			var declared machine.Declaration
			if err := json.Unmarshal([]byte(body.String), &declared); err != nil {
				d.Problem = fmt.Sprintf("the declaration stored for it is unreadable (%v); its agent sends it again within minutes", err)
			} else {
				d.Declaration = &declared
			}
		}
		out = append(out, d)
		return nil
	})
	return out, err
}
