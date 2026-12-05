package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"kairo/internal/imageref"
	"kairo/internal/orchestration"
)

const (
	BenchProject  = "kairo"
	BenchQueue    = "hardware-bench"
	BenchImage    = ControlImage
	BenchGPUImage = "docker.io/nvidia/cuda:13.3.1-devel-ubuntu24.04@sha256:4ff859525f99de5782aa73607ce24219b07dddd48d12b97c1c301d7e1cfb0a87"
)

type BenchPlan struct {
	Run       BenchRun      `json:"run"`
	Execution ExecutionSpec `json:"execution"`
	DryRun    bool          `json:"dry_run"`
}

func (s *Store) CreateBenchRun(ctx context.Context, req BenchRequest) (BenchPlan, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return BenchPlan{}, err
	}
	defer tx.Rollback()
	plan, declaration, err := planBenchTx(ctx, tx, req)
	if err != nil || req.DryRun {
		return plan, err
	}
	if plan.Run.Class == BenchNetwork {
		return s.createNetBenchTx(ctx, tx, plan)
	}
	run := &plan.Run
	if _, err = applyProjectTx(ctx, tx, declaration); err != nil {
		return BenchPlan{}, err
	}
	scopes, err := ensureScopePathTx(ctx, tx, ScopePath{Project: BenchProject, Queue: BenchQueue, Task: run.ID})
	if err != nil {
		return BenchPlan{}, err
	}
	template, err := json.Marshal(declaration.Manifest.Tasks[0].Execution)
	if err != nil {
		return BenchPlan{}, err
	}
	task := orchestrationTaskRow{taskScopeID: scopes.Task.ID, name: run.ID, queue: BenchQueue, policyID: "RunToCompletion", policyVersion: 1, template: string(template), project: BenchProject}
	decision, err := planTaskExecutionDecision(ctx, tx, task, 0, "initial", map[string]any{"dependencies_succeeded": true}, nil)
	if err != nil {
		return BenchPlan{}, err
	}
	normalized, executionID, err := submitOrchestrationDecisionTx(ctx, tx, decision)
	if err == nil && executionID == "" {
		err = fmt.Errorf("%w: the task of bench run %s was already submitted", ErrBenchConflict, run.ID)
	}
	if err != nil {
		return BenchPlan{}, err
	}
	plan.Execution = normalized
	run.ExecutionID, run.State, run.CreatedAt = executionID, BenchWaiting, now()
	kinds, err := json.Marshal(run.Kinds)
	if err != nil {
		return BenchPlan{}, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO bench_runs(id,host_id,device_id,class,kinds_json,node_id,peer_node_id,target,execution_id,state,requested_by,created_at,task_scope_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		run.ID, run.HostID, run.DeviceID, run.Class, string(kinds), run.NodeID, run.PeerNodeID, run.Target, executionID, run.State, run.RequestedBy, run.CreatedAt, scopes.Task.ID); err != nil {
		return BenchPlan{}, err
	}
	if err = linkBenchExecutionsTx(ctx, tx, run.ID, executionID); err != nil {
		return BenchPlan{}, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "hardware_bench_requested", nil, "bench_run", run.ID, nil, map[string]any{
		"host_id": run.HostID, "device_id": run.DeviceID, "class": run.Class, "kinds": run.Kinds, "node_id": run.NodeID, "execution_id": executionID, "actor": run.RequestedBy}); err != nil {
		return BenchPlan{}, err
	}
	return plan, tx.Commit()
}

func (s *Store) createNetBenchTx(ctx context.Context, tx *sql.Tx, plan BenchPlan) (BenchPlan, error) {
	run := &plan.Run
	token, _, err := newSecret("kairo_bench_")
	if err != nil {
		return BenchPlan{}, err
	}
	kinds, err := json.Marshal(run.Kinds)
	if err != nil {
		return BenchPlan{}, err
	}
	run.State, run.CreatedAt = BenchWaiting, now()
	if _, err = tx.ExecContext(ctx, `INSERT INTO bench_runs(id,host_id,device_id,class,kinds_json,node_id,peer_node_id,target,state,requested_by,created_at,net_token) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		run.ID, run.HostID, run.DeviceID, run.Class, string(kinds), run.NodeID, run.PeerNodeID, run.Target, run.State, run.RequestedBy, run.CreatedAt, token); err != nil {
		return BenchPlan{}, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "hardware_bench_requested", nil, "bench_run", run.ID, nil, map[string]any{
		"host_id": run.HostID, "device_id": run.DeviceID, "class": run.Class, "kinds": run.Kinds, "node_id": run.NodeID, "peer_node_id": *run.PeerNodeID, "actor": run.RequestedBy}); err != nil {
		return BenchPlan{}, err
	}
	return plan, tx.Commit()
}

func planBenchTx(ctx context.Context, tx *sql.Tx, req BenchRequest) (BenchPlan, orchestration.Validated, error) {
	run, template, err := planBenchRunTx(ctx, tx, req)
	if err != nil {
		return BenchPlan{}, orchestration.Validated{}, err
	}
	if run.Class == BenchNetwork {
		return BenchPlan{Run: run, DryRun: req.DryRun}, orchestration.Validated{}, nil
	}
	image := BenchImage
	if run.Class == BenchGPU {
		image = BenchGPUImage
	}
	pinned, err := imageref.Parse(image)
	if err != nil {
		return BenchPlan{}, orchestration.Validated{}, err
	}
	template.Image = "bench"
	declaration, err := orchestration.Normalize(orchestration.Manifest{SchemaVersion: orchestration.SchemaVersion, Project: orchestration.Project{Name: BenchProject},
		Images:    map[string]orchestration.Image{"bench": {Ref: image}},
		ImagePins: map[string]string{"bench": pinned.Pinned()},
		Tasks:     []orchestration.Task{{Name: run.ID, Queue: BenchQueue, DependsOn: []string{}, Policy: orchestration.PolicyRunToCompletion, Execution: template}}})
	if err != nil {
		return BenchPlan{}, orchestration.Validated{}, fmt.Errorf("bench task: %w", err)
	}
	execution, err := taskExecutionSpec(ScopePath{Project: BenchProject, Queue: BenchQueue, Task: run.ID}, declaration.Manifest.Tasks[0].Execution, run.ID, nil)
	if err != nil {
		return BenchPlan{}, orchestration.Validated{}, err
	}
	execution.Image = pinned.Pinned()
	return BenchPlan{Run: run, Execution: execution, DryRun: req.DryRun}, declaration, nil
}
