package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/store/dbtx"
)

var ErrObjectFilesRefused = errors.New("object's file list not given")

type ObjectFile struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type ObjectFileList struct {
	ObjectID string       `json:"object_id"`
	Files    []ObjectFile `json:"files,omitempty"`
	Reading  string       `json:"reading,omitempty"`
}

func (s *Store) ObjectFileList(ctx context.Context, project, name, objectID string) (ObjectFileList, error) {
	if (name == "") == (objectID == "") {
		return ObjectFileList{}, fmt.Errorf("%w: name data or an object, one of them", ErrObjectFilesRefused)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return ObjectFileList{}, err
	}
	defer tx.Rollback()
	var projectID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, project).Scan(&projectID); errors.Is(err, sql.ErrNoRows) {
		return ObjectFileList{}, fmt.Errorf("%w: no project %s", ErrObjectFilesRefused, project)
	} else if err != nil {
		return ObjectFileList{}, err
	}
	query, arg, what := `SELECT id,state,lifecycle,dropped_at IS NOT NULL,manifest FROM data_objects WHERE project_scope_id=$1 AND name=$2 AND state='packed' ORDER BY created_at DESC,id DESC LIMIT 1`, name, "data "+name
	if objectID != "" {
		query, arg, what = `SELECT id,state,lifecycle,dropped_at IS NOT NULL,manifest FROM data_objects WHERE project_scope_id=$1 AND id=$2`, objectID, "object "+objectID
	}
	var out ObjectFileList
	var state, lifecycle string
	var dropped bool
	var list sql.NullString
	if err := tx.QueryRowContext(ctx, query, projectID, arg).Scan(&out.ObjectID, &state, &lifecycle, &dropped, &list); errors.Is(err, sql.ErrNoRows) {
		return ObjectFileList{}, fmt.Errorf("%w: project %s has no packed %s", ErrObjectFilesRefused, project, what)
	} else if err != nil {
		return ObjectFileList{}, err
	}
	if state != "packed" || lifecycle != LifecycleDurable || dropped {
		return ObjectFileList{}, fmt.Errorf("%w: %s is %s %s data, not packed durable data", ErrObjectFilesRefused, out.ObjectID, lifecycle, state)
	}
	if list.Valid {
		if out.Files, err = ParseObjectFiles(list.String); err != nil {
			return ObjectFileList{}, err
		}
		return out, tx.Commit()
	}
	var copies int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_copies WHERE object_id=$1 AND state='verified' AND check_problem IS NULL`, out.ObjectID).Scan(&copies); err != nil {
		return ObjectFileList{}, err
	}
	if copies == 0 {
		return ObjectFileList{}, fmt.Errorf("%w: %s has no good durable copy yet to read its file list beside", ErrObjectFilesRefused, out.ObjectID)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET list_wanted_at=COALESCE(list_wanted_at,$1) WHERE id=$2`, dbtx.Now(), out.ObjectID); err != nil {
		return ObjectFileList{}, err
	}
	out.Reading = "its file list is being read beside its durable copy"
	return out, tx.Commit()
}

func ParseObjectFiles(list string) ([]ObjectFile, error) {
	var out []ObjectFile
	for i, line := range strings.Split(strings.TrimSuffix(list, "\n"), "\n") {
		if i == 0 || line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			return nil, fmt.Errorf("file list line %d: %d fields, not 4", i+1, len(fields))
		}
		bytes, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || bytes < 0 || !sha256Hex.MatchString(fields[2]) {
			return nil, fmt.Errorf("file list line %d: not a size and a sha256", i+1)
		}
		path, err := unescapeListPath(fields[0])
		if err != nil {
			return nil, fmt.Errorf("file list line %d: %w", i+1, err)
		}
		out = append(out, ObjectFile{Path: path, Bytes: bytes, SHA256: fields[2]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

func unescapeListPath(s string) (string, error) {
	if !strings.Contains(s, `\`) {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 == len(s) {
			return "", fmt.Errorf("a path ending in a lone backslash")
		}
		i++
		switch s[i] {
		case '\\':
			b.WriteByte('\\')
		case 't':
			b.WriteByte('\t')
		case 'r':
			b.WriteByte('\r')
		case 'n':
			b.WriteByte('\n')
		default:
			return "", fmt.Errorf("a path with the escape \\%c", s[i])
		}
	}
	return b.String(), nil
}

func listOrdersTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, declared []machine.Store) ([]CopyOrder, error) {
	var ids, roots []string
	for _, d := range declared {
		if d.Class == machine.StoreDurable && d.MovedFrom == "" && me.Serves(d, executorID) {
			ids, roots = append(ids, d.ID), append(roots, d.Root)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	var out []CopyOrder
	err := dbtx.EachRow(ctx, tx, `SELECT DISTINCT ON (d.id) d.id,c.store_id,c.root,c.month FROM data_objects d
		JOIN unnest($1::text[],$2::text[]) AS s(store_id,root) ON true
		JOIN object_copies c ON c.object_id=d.id AND c.store_id=s.store_id AND c.root=s.root AND c.state='verified' AND c.check_problem IS NULL
		WHERE d.list_wanted_at IS NOT NULL AND d.manifest IS NULL AND d.dropped_at IS NULL
		ORDER BY d.id,c.store_id`, []any{ids, roots}, func(rows *sql.Rows) error {
		o := CopyOrder{SendList: true, ListOnly: true}
		if err := rows.Scan(&o.ObjectID, &o.StoreID, &o.Root, &o.Month); err != nil {
			return err
		}
		out = append(out, o)
		return nil
	})
	return out, err
}

type ObjectFileSource struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
	Token  string `json:"token"`
}

type ObjectFilePlace struct {
	StoreID string `json:"store_id"`
	Root    string `json:"root"`
	Dir     string `json:"dir"`
}

type ObjectFileSources struct {
	Local *ObjectFilePlace   `json:"local,omitempty"`
	Peers []ObjectFileSource `json:"peers,omitempty"`
	Wait  string             `json:"wait,omitempty"`
}

const objectReadTTL = time.Hour

func (s *Store) ObjectFileSources(ctx context.Context, executorID, url string) (ObjectFileSources, error) {
	objectID, path, ok := orchestration.ParseObjectFileURL(url)
	if !ok {
		return ObjectFileSources{}, fmt.Errorf("%w: %s is no object's file", ErrStreamReportRefused, url)
	}
	wants, _, err := leasedStreamFileTx(ctx, s.db, executorID, url)
	if err != nil {
		return ObjectFileSources{}, err
	}
	if len(wants) == 0 {
		return ObjectFileSources{}, fmt.Errorf("%w: %s is no file of a stream an execution leased on the node of %s reads", ErrStreamReportRefused, url, executorID)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return ObjectFileSources{}, err
	}
	defer tx.Rollback()
	at := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `DELETE FROM object_reads WHERE expires_at<$1`, at.Format(time.RFC3339Nano)); err != nil {
		return ObjectFileSources{}, err
	}
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return ObjectFileSources{}, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return ObjectFileSources{}, err
	}
	type place struct{ node, store, root, dir, state string }
	var places []place
	err = dbtx.EachRow(ctx, tx, `SELECT x.node_id,p.store_id,p.root,p.path,p.state FROM object_placements p JOIN executors x ON x.id=p.executor_id
		WHERE p.object_id=$1 ORDER BY x.node_id,p.store_id`, []any{objectID}, func(rows *sql.Rows) error {
		var p place
		if err := rows.Scan(&p.node, &p.store, &p.root, &p.dir, &p.state); err != nil {
			return err
		}
		for _, d := range declared {
			if d.ID == p.store && d.Class == machine.StoreVolatile && d.Root == p.root && d.Node == p.node && d.MovedFrom == "" {
				places = append(places, p)
			}
		}
		return nil
	})
	if err != nil {
		return ObjectFileSources{}, err
	}
	var out ObjectFileSources
	fetching := false
	for _, p := range places {
		fetching = fetching || p.state == "fetching"
		if p.state != "ready" || p.node != me.nodeID {
			continue
		}
		for _, d := range declared {
			if d.ID == p.store && me.Serves(d, executorID) {
				out.Local = &ObjectFilePlace{StoreID: p.store, Root: p.root, Dir: p.dir}
			}
		}
	}
	for _, p := range places {
		if out.Local != nil || len(out.Peers) == maxRawSources {
			break
		}
		if p.state != "ready" || p.node == me.nodeID {
			continue
		}
		addr, err := NodePackAddrTx(ctx, tx, p.node)
		if err != nil {
			return ObjectFileSources{}, err
		}
		if addr == "" {
			continue
		}
		token, hash, err := dbtx.NewSecret("kor_")
		if err != nil {
			return ObjectFileSources{}, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO object_reads(token_hash,object_id,path,node_id,store_id,root,reader_executor_id,created_at,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			hash, objectID, path, p.node, p.store, p.root, executorID, at.Format(time.RFC3339Nano), at.Add(objectReadTTL).Format(time.RFC3339Nano)); err != nil {
			return ObjectFileSources{}, err
		}
		out.Peers = append(out.Peers, ObjectFileSource{NodeID: p.node, Addr: addr, Token: token})
	}
	if out.Local != nil || len(out.Peers) > 0 {
		if err := noteInputsReadTx(ctx, tx, []string{objectID}); err != nil {
			return ObjectFileSources{}, err
		}
	}
	if out.Local == nil && len(out.Peers) == 0 {
		ordered, err := orderFetchTx(ctx, tx, declared, objectID, me.nodeID)
		if err != nil {
			return ObjectFileSources{}, err
		}
		switch {
		case ordered || fetching:
			out.Wait = "object " + objectID + " is being brought to a node to be read from"
		default:
			out.Wait = "object " + objectID + " is on no node, and " + me.nodeID + " has no volatile store with room to bring it to"
		}
	}
	return out, tx.Commit()
}

type ObjectRead struct {
	StoreID string `json:"store_id"`
	Root    string `json:"root"`
	Dir     string `json:"dir"`
}

func (s *Store) AuthorizeObjectRead(ctx context.Context, nodeID, objectID, path, token string) (ObjectRead, error) {
	var read ObjectRead
	var expires string
	err := s.db.QueryRowContext(ctx, `SELECT r.store_id,r.root,p.path,r.expires_at FROM object_reads r
		JOIN object_placements p ON p.object_id=r.object_id AND p.store_id=r.store_id AND p.root=r.root AND p.state='ready'
		JOIN executors x ON x.id=p.executor_id AND x.node_id=r.node_id
		WHERE r.token_hash=$1 AND r.object_id=$2 AND r.path=$3 AND r.node_id=$4`, dbtx.HashToken(token), objectID, path, nodeID).Scan(&read.StoreID, &read.Root, &read.Dir, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return read, dbtx.ErrNotFound
	}
	if err != nil {
		return read, err
	}
	if at, parseErr := time.Parse(time.RFC3339Nano, expires); parseErr != nil || !time.Now().Before(at) {
		return read, dbtx.ErrNotFound
	}
	return read, nil
}
