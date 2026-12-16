package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
)

var ErrMachineConflict = dbtx.ErrMachineConflict

type MachineChange struct {
	UUID string `json:"uuid"`
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
}

type MachineApplyResult struct {
	Changes         []MachineChange    `json:"changes"`
	Unchanged       int                `json:"unchanged"`
	HostChanges     []HostChange       `json:"host_changes"`
	UnchangedHosts  int                `json:"unchanged_hosts"`
	StoreChanges    []data.StoreChange `json:"store_changes"`
	UnchangedStores int                `json:"unchanged_stores"`
	ClearedSettings []DeviceSetting    `json:"cleared_settings"`
	DryRun          bool               `json:"dry_run"`
	SelfDeclared    []string           `json:"self_declared,omitempty"`
	SelfPending     []string           `json:"self_pending,omitempty"`
}

type DeclaredGPU struct {
	UUID       string  `json:"uuid"`
	NodeID     string  `json:"node_id"`
	ResourceID *string `json:"resource_id,omitempty"`
	State      string  `json:"state"`
	DeclaredAt string  `json:"declared_at"`
	LeavingAt  string  `json:"leaving_at,omitempty"`
}

type UndeclaredGPU struct {
	UUID            string  `json:"uuid"`
	NodeID          string  `json:"node_id"`
	ProviderID      string  `json:"provider_id"`
	DeclaredNodeID  *string `json:"declared_node_id,omitempty"`
	FirstObservedAt string  `json:"first_observed_at"`
	LastObservedAt  string  `json:"last_observed_at"`
}

type Machines struct {
	GPUs         []DeclaredGPU          `json:"gpus"`
	Undeclared   []UndeclaredGPU        `json:"undeclared"`
	Hosts        []machine.Host         `json:"hosts"`
	Devices      []machine.DevicePolicy `json:"devices"`
	Stores       []machine.Store        `json:"stores"`
	Declarations []NodeDeclaration      `json:"declarations"`
}

func (s *Store) ApplyMachines(ctx context.Context, spec machine.Spec, dryRun bool) (MachineApplyResult, error) {
	return s.ApplyMachinesForced(ctx, spec, dryRun, false)
}

func (s *Store) ApplyMachinesForced(ctx context.Context, spec machine.Spec, dryRun, force bool) (MachineApplyResult, error) {
	if err := spec.Validate(); err != nil {
		return MachineApplyResult{}, err
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return MachineApplyResult{}, err
	}
	defer tx.Rollback()
	spec, selfDeclared, selfPending, err := keepSelfDeclaredTx(ctx, tx, spec)
	if err != nil {
		return MachineApplyResult{}, err
	}
	result, wrote, err := applyMachinesTx(ctx, tx, spec, nil, nil, dryRun, force)
	result.SelfDeclared, result.SelfPending = selfDeclared, selfPending
	if err != nil || !wrote {
		return result, err
	}
	return result, tx.Commit()
}

func applyMachinesTx(ctx context.Context, tx *sql.Tx, spec machine.Spec, scope, letGo map[string]bool, dryRun, force bool) (MachineApplyResult, bool, error) {
	var err error
	referenced := spec.NodeIDs()
	if scope != nil {
		referenced = nil
		for node := range scope {
			referenced = append(referenced, node)
		}
		for _, host := range spec.Hosts {
			if host.Controller != "" && slices.ContainsFunc(host.Nodes, func(n string) bool { return scope[n] }) {
				referenced = append(referenced, host.Controller)
			}
		}
		sort.Strings(referenced)
	}
	var unknown []string
	for _, nodeID := range referenced {
		var found int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE id=$1`, nodeID).Scan(&found); err != nil {
			return MachineApplyResult{}, false, err
		}
		if found == 0 {
			unknown = append(unknown, nodeID)
		}
	}
	if len(unknown) != 0 {
		return MachineApplyResult{}, false, fmt.Errorf("unknown node %s (a node is known once its daemon or agent has started)", strings.Join(unknown, ", "))
	}
	current := map[string][]string{}
	rows, err := tx.QueryContext(ctx, `SELECT uuid,node_id FROM machine_gpus ORDER BY uuid,node_id`)
	if err != nil {
		return MachineApplyResult{}, false, err
	}
	for rows.Next() {
		var uuid, nodeID string
		if err = rows.Scan(&uuid, &nodeID); err != nil {
			rows.Close()
			return MachineApplyResult{}, false, err
		}
		current[uuid] = append(current[uuid], nodeID)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return MachineApplyResult{}, false, err
	}
	declared := spec.GPUs()
	result := MachineApplyResult{Changes: []MachineChange{}, DryRun: dryRun}
	for uuid, to := range declared {
		if from := strings.Join(current[uuid], ","); from == strings.Join(to, ",") {
			result.Unchanged++
		} else {
			result.Changes = append(result.Changes, MachineChange{UUID: uuid, From: from, To: strings.Join(to, ",")})
		}
	}
	for uuid, from := range current {
		if _, kept := declared[uuid]; !kept {
			result.Changes = append(result.Changes, MachineChange{UUID: uuid, From: strings.Join(from, ",")})
		}
	}
	sort.Slice(result.Changes, func(i, j int) bool { return result.Changes[i].UUID < result.Changes[j].UUID })
	var leased []string
	for _, change := range result.Changes {
		var holders int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_instances r JOIN lease_items li ON li.resource_id=r.id JOIN leases l ON l.id=li.lease_id
			WHERE r.kind='gpu' AND r.stable_identity=$1 AND strpos(','||$2||',',','||r.node_id||',')=0 AND l.state IN('reserved','prepared','active','releasing','stale','revocation_requested')`, change.UUID, change.To).Scan(&holders); err != nil {
			return MachineApplyResult{}, false, err
		}
		if holders != 0 {
			leased = append(leased, change.UUID)
		}
	}
	if len(leased) != 0 {
		return MachineApplyResult{}, false, fmt.Errorf("%w: %s (wait until the work on it has ended)", ErrMachineConflict, strings.Join(leased, ", "))
	}
	if result.HostChanges, result.UnchangedHosts, err = hostChangesTx(ctx, tx, spec); err != nil {
		return MachineApplyResult{}, false, err
	}
	if result.StoreChanges, result.UnchangedStores, err = data.StoreChangesTx(ctx, tx, spec); err != nil {
		return MachineApplyResult{}, false, err
	}
	checked := spec.Stores
	if scope != nil {
		checked = nil
		for _, change := range result.StoreChanges {
			if change.To != nil {
				checked = append(checked, *change.To)
			}
		}
	}
	if err = data.CheckStoresTx(ctx, tx, checked); err != nil {
		return MachineApplyResult{}, false, err
	}
	if err = data.CheckStoresKeepTheirNodeTx(ctx, tx, result.StoreChanges); err != nil {
		return MachineApplyResult{}, false, err
	}
	if scope != nil {
		if err = outOfScope(result, scope); err != nil {
			return MachineApplyResult{}, false, err
		}
	}
	if len(result.StoreChanges) != 0 {
		if err = data.CheckScratchBeingDeletedTx(ctx, tx, spec.Stores, scope); err != nil {
			return MachineApplyResult{}, false, err
		}
		if err = data.CheckStoresInUseTx(ctx, tx, result.StoreChanges, spec.Stores); err != nil {
			return MachineApplyResult{}, false, err
		}
		if !force {
			letting, hint := result.StoreChanges, "apply with --force to let it go anyway"
			if scope != nil {
				letting = slices.DeleteFunc(slices.Clone(result.StoreChanges), func(c data.StoreChange) bool { return letGo[c.Store] })
				hint = "list it in let_go in the host's " + machine.DeclarationFile + " to let it go anyway"
			}
			if err = data.CheckStoresLetGoTx(ctx, tx, letting, spec.Stores, hint); err != nil {
				return MachineApplyResult{}, false, err
			}
		}
	}
	policies := spec.DevicePolicies()
	var hosts map[string]bool
	if scope != nil {
		hosts = scopedHosts(result.HostChanges, spec.Hosts, scope)
	}
	if result.ClearedSettings, err = uncontrollableSettingsTx(ctx, tx, policies); err != nil {
		return MachineApplyResult{}, false, err
	}
	if hosts != nil {
		result.ClearedSettings = slices.DeleteFunc(result.ClearedSettings, func(s DeviceSetting) bool { return !hosts[s.HostID] })
	}
	if dryRun || len(result.Changes) == 0 && len(result.HostChanges) == 0 && len(result.StoreChanges) == 0 {
		return result, false, nil
	}
	if err = writeMachineChangesTx(ctx, tx, result, declared, policies, hosts, scope); err != nil {
		return MachineApplyResult{}, false, machineWriteError{err}
	}
	return result, true, nil
}

type machineWriteError struct{ err error }

func (e machineWriteError) Error() string { return e.err.Error() }

func (e machineWriteError) Unwrap() error { return e.err }

func writeMachineChangesTx(ctx context.Context, tx *sql.Tx, result MachineApplyResult, declared map[string][]string, policies []machine.DevicePolicy, hosts, scope map[string]bool) error {
	var nodes []string
	if scope != nil {
		nodes = slices.Sorted(maps.Keys(scope))
	}
	t := now()
	for _, change := range result.Changes {
		if _, err := tx.ExecContext(ctx, `DELETE FROM machine_gpus WHERE uuid=$1 AND strpos(','||$2||',',','||node_id||',')=0`, change.UUID, change.To); err != nil {
			return err
		}
		for _, to := range declared[change.UUID] {
			if _, err := tx.ExecContext(ctx, `INSERT INTO machine_gpus(uuid,node_id,declared_at) VALUES($1,$2,$3) ON CONFLICT(uuid,node_id) DO NOTHING`, change.UUID, to, t); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE external_claims SET cleared_at=$1 WHERE cleared_at IS NULL AND resource_id IN(SELECT id FROM resource_instances WHERE kind='gpu' AND stable_identity=$2
			AND strpos(','||$3||',',','||node_id||',')=0 AND ($4::text[] IS NULL OR node_id=ANY($4::text[])))`, t, change.UUID, change.To, nodes); err != nil {
			return err
		}
		if err := appendCoordinationEventTx(ctx, tx, "gpu_declaration_changed", nil, "gpu", change.UUID, nil, change); err != nil {
			return err
		}
	}
	if err := applyHostsTx(ctx, tx, result.HostChanges, t); err != nil {
		return err
	}
	if err := data.ApplyStoresTx(ctx, tx, result.StoreChanges, t); err != nil {
		return err
	}
	for _, setting := range result.ClearedSettings {
		if err := deleteDeviceSettingTx(ctx, tx, setting, "declaration"); err != nil {
			return err
		}
	}
	return pruneDeviceStateTx(ctx, tx, policies, hosts)
}

func scopedHosts(changes []HostChange, hosts []machine.Host, scope map[string]bool) map[string]bool {
	out := map[string]bool{}
	inScope := func(h *machine.Host) bool {
		return h != nil && slices.ContainsFunc(h.Nodes, func(n string) bool { return scope[n] })
	}
	for _, host := range hosts {
		if inScope(&host) {
			out[host.ID] = true
		}
	}
	for _, change := range changes {
		if inScope(change.From) || inScope(change.To) {
			out[change.Host] = true
		}
	}
	return out
}

func outOfScope(result MachineApplyResult, scope map[string]bool) error {
	within := func(nodes string) bool {
		for _, node := range strings.Split(nodes, ",") {
			if node != "" && !scope[node] {
				return false
			}
		}
		return true
	}
	for _, change := range result.Changes {
		from, to := strings.Split(change.From, ","), strings.Split(change.To, ",")
		for _, node := range append(slices.Clone(from), to...) {
			if node != "" && !scope[node] && slices.Contains(from, node) != slices.Contains(to, node) {
				return fmt.Errorf("declaration of %s would change %s on node %s (%s -> %s)", scopeNames(scope), change.UUID, node, change.From, change.To)
			}
		}
	}
	for _, change := range result.HostChanges {
		for _, h := range []*machine.Host{change.From, change.To} {
			if h != nil && !within(strings.Join(h.Nodes, ",")) {
				return fmt.Errorf("declaration of %s would change host %s of other nodes", scopeNames(scope), change.Host)
			}
		}
	}
	for _, change := range result.StoreChanges {
		for _, st := range []*machine.Store{change.From, change.To} {
			if st != nil && !scope[st.Node] {
				return fmt.Errorf("declaration of %s would change store %s of node %s", scopeNames(scope), change.Store, st.Node)
			}
		}
	}
	return nil
}

func scopeNames(scope map[string]bool) string {
	names := make([]string, 0, len(scope))
	for node := range scope {
		names = append(names, node)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func (s *Store) ListMachines(ctx context.Context) (Machines, error) {
	out := Machines{GPUs: []DeclaredGPU{}, Undeclared: []UndeclaredGPU{}}
	spec, err := declaredSpec(ctx, s.db)
	if err != nil {
		return out, err
	}
	out.Hosts = append([]machine.Host{}, spec.Hosts...)
	out.Devices = append([]machine.DevicePolicy{}, spec.DevicePolicies()...)
	if out.Stores, err = data.DeclaredStores(ctx, s.db); err != nil {
		return out, err
	}
	if out.Declarations, err = declarationsOf(ctx, s.db); err != nil {
		return out, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT d.uuid,d.node_id,d.declared_at,COALESCE(d.leaving_at,''),r.id,r.node_id,
		(SELECT valid_until FROM resource_observations o WHERE o.resource_id=r.id ORDER BY id DESC LIMIT 1)
		FROM machine_gpus d LEFT JOIN resource_instances r ON r.id=COALESCE(
			(SELECT own.id FROM resource_instances own WHERE own.kind='gpu' AND own.stable_identity=d.uuid AND own.node_id=d.node_id ORDER BY own.id LIMIT 1),
			(SELECT old.id FROM resource_instances old WHERE old.kind='gpu' AND old.stable_identity=d.uuid AND NOT EXISTS(
				SELECT 1 FROM machine_gpus kept WHERE kept.uuid=d.uuid AND kept.node_id=old.node_id) ORDER BY old.id LIMIT 1))
		ORDER BY d.node_id,d.uuid`)
	if err != nil {
		return out, err
	}
	stamp := time.Now().UTC()
	for rows.Next() {
		var gpu DeclaredGPU
		var resourceNode, valid sql.NullString
		if err = rows.Scan(&gpu.UUID, &gpu.NodeID, &gpu.DeclaredAt, &gpu.LeavingAt, &gpu.ResourceID, &resourceNode, &valid); err != nil {
			rows.Close()
			return out, err
		}
		switch {
		case gpu.ResourceID == nil:
			gpu.State = "unseen"
		case resourceNode.String != gpu.NodeID:
			gpu.State = "pending"
		default:
			gpu.State = "stale"
			if deadline, e := time.Parse(time.RFC3339Nano, valid.String); valid.Valid && e == nil && deadline.After(stamp) {
				gpu.State = "observed"
			}
		}
		out.GPUs = append(out.GPUs, gpu)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return out, err
	}
	rows, err = s.db.QueryContext(ctx, `SELECT u.uuid,u.node_id,u.provider_id,
		(SELECT string_agg(d.node_id,',' ORDER BY d.node_id) FROM machine_gpus d WHERE d.uuid=u.uuid),
		u.first_observed_at,u.last_observed_at
		FROM undeclared_gpus u JOIN nodes n ON n.id=u.node_id WHERE n.enabled ORDER BY u.node_id,u.uuid`)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var gpu UndeclaredGPU
		if err = rows.Scan(&gpu.UUID, &gpu.NodeID, &gpu.ProviderID, &gpu.DeclaredNodeID, &gpu.FirstObservedAt, &gpu.LastObservedAt); err != nil {
			return out, err
		}
		out.Undeclared = append(out.Undeclared, gpu)
	}
	return out, rows.Err()
}

func registerGPUTx(ctx context.Context, tx *sql.Tx, resource ResourceInstance, nodeID, t string) (string, bool, error) {
	var declared int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM machine_gpus WHERE uuid=$1 AND node_id=$2`, resource.StableIdentity, nodeID).Scan(&declared); err != nil {
		return "", false, err
	}
	if declared == 0 {
		return "", false, nil
	}
	takeOver := func(id, fromNode string) error {
		var holders int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_items li JOIN leases l ON l.id=li.lease_id WHERE li.resource_id=$1 AND l.state IN('reserved','prepared','active','releasing','stale','revocation_requested')`, id).Scan(&holders); err != nil {
			return err
		}
		if holders != 0 {
			return fmt.Errorf("%w: gpu %s is declared for node %s but still leased on node %s", ErrOwnershipConflict, id, nodeID, fromNode)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE resource_instances SET node_id=$1,provider_id=$2,updated_at=$3 WHERE id=$4`, resource.NodeID, resource.ProviderID, t, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE external_claims SET cleared_at=$1 WHERE resource_id=$2 AND cleared_at IS NULL`, t, id); err != nil {
			return err
		}
		return appendCoordinationEventTx(ctx, tx, "gpu_ownership_transferred", nil, "resource", id, nil, map[string]string{"uuid": resource.StableIdentity, "from_node": fromNode, "to_node": resource.NodeID, "provider_id": resource.ProviderID})
	}
	var ownID, ownProvider string
	err := tx.QueryRowContext(ctx, `SELECT id,provider_id FROM resource_instances WHERE kind='gpu' AND stable_identity=$1 AND node_id=$2 ORDER BY id<>$3 LIMIT 1`, resource.StableIdentity, nodeID, resource.ID).Scan(&ownID, &ownProvider)
	if err == nil {
		if ownProvider == resource.ProviderID {
			return ownID, true, nil
		}
		return ownID, true, takeOver(ownID, nodeID)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, err
	}
	var fromNode, fromIdentity string
	err = tx.QueryRowContext(ctx, `SELECT node_id,stable_identity FROM resource_instances WHERE id=$1`, resource.ID).Scan(&fromNode, &fromIdentity)
	if errors.Is(err, sql.ErrNoRows) {
		return resource.ID, true, nil
	}
	if err != nil {
		return "", false, err
	}
	if fromIdentity != resource.StableIdentity {
		return resource.ID + "@" + nodeID, true, nil
	}
	var shared int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM machine_gpus WHERE uuid=$1 AND node_id=$2`, resource.StableIdentity, fromNode).Scan(&shared); err != nil {
		return "", false, err
	}
	if shared != 0 {
		return resource.ID + "@" + nodeID, true, nil
	}
	return resource.ID, true, takeOver(resource.ID, fromNode)
}

func recordUndeclaredGPUsTx(ctx context.Context, tx *sql.Tx, providerID, nodeID string, uuids []string, t string) error {
	keep := map[string]bool{}
	for _, uuid := range uuids {
		keep[uuid] = true
		if _, err := tx.ExecContext(ctx, `INSERT INTO undeclared_gpus(provider_id,uuid,node_id,first_observed_at,last_observed_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT(provider_id,uuid) DO UPDATE SET node_id=excluded.node_id,last_observed_at=excluded.last_observed_at`, providerID, uuid, nodeID, t, t); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT uuid FROM undeclared_gpus WHERE provider_id=$1`, providerID)
	if err != nil {
		return err
	}
	var gone []string
	for rows.Next() {
		var uuid string
		if err = rows.Scan(&uuid); err != nil {
			rows.Close()
			return err
		}
		if !keep[uuid] {
			gone = append(gone, uuid)
		}
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, uuid := range gone {
		if _, err = tx.ExecContext(ctx, `DELETE FROM undeclared_gpus WHERE provider_id=$1 AND uuid=$2`, providerID, uuid); err != nil {
			return err
		}
	}
	return nil
}

const declaredGPUFilter = `EXISTS(SELECT 1 FROM machine_gpus d WHERE d.uuid=ri.stable_identity AND d.node_id=ri.node_id AND d.leaving_at IS NULL)`

func sameDevice(x string) string {
	return `(SELECT sib.id FROM resource_instances sib JOIN resource_instances self ON self.id=` + x + ` AND self.kind='gpu' WHERE sib.kind='gpu' AND sib.stable_identity=self.stable_identity UNION SELECT ` + x + `)`
}
