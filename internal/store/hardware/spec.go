package hardware

import (
	"context"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

func DeclaredSpec(ctx context.Context, q dbtx.Queryer) (machine.Spec, error) {
	var spec machine.Spec
	rows, err := q.QueryContext(ctx, `SELECT node_id,uuid FROM machine_gpus ORDER BY node_id,uuid`)
	if err != nil {
		return spec, err
	}
	for rows.Next() {
		var nodeID, uuid string
		if err = rows.Scan(&nodeID, &uuid); err != nil {
			rows.Close()
			return spec, err
		}
		if n := len(spec.Nodes); n == 0 || spec.Nodes[n-1].ID != nodeID {
			spec.Nodes = append(spec.Nodes, machine.Node{ID: nodeID})
		}
		last := &spec.Nodes[len(spec.Nodes)-1]
		last.GPUs = append(last.GPUs, uuid)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return spec, err
	}
	spec.Hosts, err = dbtx.DeclaredHosts(ctx, q)
	return spec, err
}
