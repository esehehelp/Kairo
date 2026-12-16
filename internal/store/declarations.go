package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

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
	result, problem, err := applyDeclarationTx(ctx, tx, nodeID, d, dryRun)
	if err != nil || dryRun {
		return err == nil && problem == "", result, problem, err
	}
	if problem == "" {
		_, err = tx.ExecContext(ctx, `UPDATE node_declarations SET applied_hash=declaration_hash,applied_at=$2,problem=NULL,checked_at=$2 WHERE node_id=$1`, nodeID, t)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE node_declarations SET problem=$2,checked_at=$3 WHERE node_id=$1`, nodeID, problem, t)
	}
	return err == nil && problem == "", result, problem, err
}

func applyDeclarationTx(ctx context.Context, tx *sql.Tx, nodeID string, d machine.Declaration, dryRun bool) (MachineApplyResult, string, error) {
	refused := MachineApplyResult{Changes: []MachineChange{}, DryRun: dryRun}
	current, err := currentSpecTx(ctx, tx)
	if err != nil {
		return refused, "", err
	}
	if err = current.HeldElsewhere(nodeID, d); err != nil {
		return refused, err.Error(), nil
	}
	merged, err := current.WithPart(nodeID, d)
	if err != nil {
		return refused, err.Error(), nil
	}
	if err = merged.Validate(); err != nil {
		return refused, err.Error(), nil
	}
	letGo := map[string]bool{}
	for _, id := range d.LetGo {
		letGo[id] = true
	}
	result, _, err := applyMachinesTx(ctx, tx, merged, map[string]bool{nodeID: true}, letGo, dryRun, false)
	var writing machineWriteError
	switch {
	case err == nil:
		return result, "", nil
	case errors.As(err, &writing) || dbtx.Infrastructure(err):
		return refused, "", err
	}
	return refused, err.Error(), nil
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
