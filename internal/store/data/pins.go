package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sort"
	"strings"

	"kairo/internal/orchestration"
	"kairo/internal/store/dbtx"
)

const executionGateOpenSQL = `NOT EXISTS(SELECT 1 FROM admission_gates g WHERE g.scope_id IN(e.project_scope_id,e.queue_scope_id,e.task_scope_id) AND g.state<>'open')`

type pinReader struct {
	who     string
	inputs  []map[string]any
	streams string
	node    string
	leased  []string
	raws    map[string]bool
	task    bool
}

func (r pinReader) on(nodeID string) bool {
	if r.task || nodeID == "" {
		return true
	}
	if r.node != "" && r.node != nodeID {
		return false
	}
	for _, n := range r.leased {
		if n != nodeID {
			return false
		}
	}
	return true
}

func (r pinReader) reads(ref map[string]string) bool {
	for _, in := range r.inputs {
		match := true
		for k, v := range ref {
			if s, ok := in[k].(string); !ok || s != v {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

type pinIndex struct {
	readers   map[string][]pinReader
	streamers []pinReader
	keys      map[string]map[string]bool
	latest    map[[2]string]string
}

func loadPinsTx(ctx context.Context, q dbtx.Queryer) (*pinIndex, error) {
	p := &pinIndex{readers: map[string][]pinReader{}, keys: map[string]map[string]bool{}, latest: map[[2]string]string{}}
	unknown := map[string][]map[string]bool{}
	add := func(project string, r pinReader) {
		p.readers[project] = append(p.readers[project], r)
		if p.keys[project] == nil {
			p.keys[project] = map[string]bool{}
		}
		for _, in := range r.inputs {
			for k := range in {
				p.keys[project][k] = true
			}
		}
	}
	err := dbtx.EachRow(ctx, q, `SELECT t.project_scope_id,t.name,COALESCE(t.execution_template_json::jsonb->'inputs','[]'::jsonb)::text FROM orchestration_tasks t
		JOIN coordination_scopes ts ON ts.id=t.task_scope_id
		WHERE t.state IN('pending','running') AND jsonb_typeof(t.execution_template_json::jsonb->'inputs')='array'
		AND NOT EXISTS(SELECT 1 FROM admission_gates g WHERE g.scope_id IN(t.project_scope_id,ts.parent_id,t.task_scope_id) AND g.state<>'open') ORDER BY t.name`, nil, func(rows *sql.Rows) error {
		var project, name, inputs string
		if err := rows.Scan(&project, &name, &inputs); err != nil {
			return err
		}
		r := pinReader{who: "task " + name + " reads it", task: true}
		if err := json.Unmarshal([]byte(inputs), &r.inputs); err != nil {
			return nil
		}
		add(project, r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, q, `SELECT e.id,COALESCE(e.project_scope_id,''),COALESCE(e.inputs_json,''),COALESCE(e.streams_json,''),COALESCE(e.executor_selector_json::jsonb->>'node',''),
		COALESCE((SELECT string_agg(DISTINCT x.node_id,',') FROM leases l JOIN executors x ON x.id=l.executor_id WHERE l.execution_id=e.id AND l.state IN('reserved','prepared','active','releasing')),'')
		FROM execution_requests e WHERE e.state IN('waiting','authorized','started') AND (e.inputs_json IS NOT NULL OR e.streams_json IS NOT NULL)
		AND (e.state<>'waiting' OR `+executionGateOpenSQL+`) ORDER BY e.id`, nil, func(rows *sql.Rows) error {
		var id, project, inputs, streams, node, leased string
		if err := rows.Scan(&id, &project, &inputs, &streams, &node, &leased); err != nil {
			return err
		}
		r := pinReader{node: node}
		if leased != "" {
			r.leased = strings.Split(leased, ",")
		}
		if streams != "" {
			s := r
			s.who, s.streams = "execution "+id+" streams it", streams
			if len(s.leased) != 0 {
				s.raws = map[string]bool{}
				var decls []orchestration.StreamDecl
				if err := json.Unmarshal([]byte(streams), &decls); err == nil {
					for _, f := range streamNeeds(decls) {
						if f.sha256 == "" {
							unknown[f.url] = append(unknown[f.url], s.raws)
						}
					}
				}
			}
			p.streamers = append(p.streamers, s)
		}
		if inputs != "" && project != "" {
			r.who = "execution " + id + " reads it"
			if err := json.Unmarshal([]byte(inputs), &r.inputs); err == nil {
				add(project, r)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(unknown) == 0 {
		return p, nil
	}
	err = dbtx.EachRow(ctx, q, `SELECT url,sha256 FROM raw_identities WHERE url=ANY($1::text[])`, []any{slices.Collect(maps.Keys(unknown))}, func(rows *sql.Rows) error {
		var url, sha string
		if err := rows.Scan(&url, &sha); err != nil {
			return err
		}
		for _, raws := range unknown[url] {
			raws[sha] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (p *pinIndex) raw(sha256, nodeID string) string {
	for _, r := range p.streamers {
		if (r.raws[sha256] || strings.Contains(r.streams, sha256)) && r.on(nodeID) {
			return r.who
		}
	}
	return ""
}

type pinFacts struct {
	kind, sourceID, project, name, task, taskProject string
	before                                           []string
}

func (p *pinIndex) objectsTx(ctx context.Context, q dbtx.Queryer, ids []string, nodeID string) (map[string]string, error) {
	out := map[string]string{}
	var asked []string
	for _, id := range ids {
		if id != "" {
			asked = append(asked, id)
		}
	}
	if len(asked) == 0 || len(p.readers) == 0 {
		return out, nil
	}
	facts := map[string]*pinFacts{}
	err := dbtx.EachRow(ctx, q, `SELECT d.id,d.kind,d.source_id,COALESCE(d.project_scope_id,''),COALESCE(d.name,''),COALESCE(t.name,''),COALESCE(t.project_scope_id,'')
		FROM data_objects d LEFT JOIN orchestration_task_executions o ON d.kind='output' AND o.execution_id=d.source_id LEFT JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
		WHERE d.id=ANY($1::text[])`, []any{asked}, func(rows *sql.Rows) error {
		f := &pinFacts{}
		var id string
		if err := rows.Scan(&id, &f.kind, &f.sourceID, &f.project, &f.name, &f.task, &f.taskProject); err != nil {
			return err
		}
		if len(p.readers[f.project]) > 0 {
			facts[id] = f
		}
		return nil
	})
	if err != nil || len(facts) == 0 {
		return out, err
	}
	roots := make([]string, 0, len(facts))
	for id := range facts {
		roots = append(roots, id)
	}
	sort.Strings(roots)
	err = dbtx.EachRow(ctx, q, `WITH RECURSIVE before(root,id) AS (SELECT regenerated_as,id FROM data_objects WHERE regenerated_as=ANY($1::text[])
		UNION SELECT b.root,d.id FROM data_objects d JOIN before b ON d.regenerated_as=b.id) SELECT root,id FROM before ORDER BY root,id`, []any{roots}, func(rows *sql.Rows) error {
		var root, id string
		if err := rows.Scan(&root, &id); err != nil {
			return err
		}
		facts[root].before = append(facts[root].before, id)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, id := range roots {
		why, err := p.objectTx(ctx, q, id, facts[id], nodeID)
		if err != nil {
			return nil, err
		}
		if why != "" {
			out[id] = why
		}
	}
	return out, nil
}

func (p *pinIndex) objectTx(ctx context.Context, q dbtx.Queryer, objectID string, f *pinFacts, nodeID string) (string, error) {
	refs := []map[string]string{{"object": objectID}}
	for _, id := range f.before {
		refs = append(refs, map[string]string{"object": id})
	}
	if f.name != "" {
		refs = append(refs, map[string]string{"data": f.name})
	}
	keys := p.keys[f.project]
	if f.kind == ObjectRunSnapshot && keys["checkpoint"] {
		more, err := checkpointRefsTx(ctx, q, objectID)
		if err != nil {
			return "", err
		}
		refs = append(refs, more...)
	}
	if f.kind == ObjectOutput && f.task != "" && keys["task"] && p.readsTask(f.project, f.task) {
		key := [2]string{f.taskProject, f.task}
		latest, ok := p.latest[key]
		if !ok {
			var err error
			latest, err = latestRunTx(ctx, q, f.taskProject, f.task)
			if err != nil && !errors.Is(err, dbtx.ErrNotFound) {
				return "", err
			}
			p.latest[key] = latest
		}
		if latest == f.sourceID {
			refs = append(refs, map[string]string{"task": f.task})
		}
	}
	readers := p.readers[f.project]
	for _, ref := range refs {
		for _, r := range readers {
			if r.task && r.reads(ref) {
				return r.who, nil
			}
		}
		for _, r := range readers {
			if !r.task && r.on(nodeID) && r.reads(ref) {
				return r.who, nil
			}
		}
	}
	return "", nil
}

func (p *pinIndex) readsTask(project, task string) bool {
	for _, r := range p.readers[project] {
		for _, in := range r.inputs {
			if s, ok := in["task"].(string); ok && s == task {
				return true
			}
		}
	}
	return false
}
