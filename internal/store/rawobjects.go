package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func checkObjectRawsTx(ctx context.Context, tx *sql.Tx, projectID string, m orchestration.Manifest) error {
	names := make([]string, 0, len(m.Raws))
	for name := range m.Raws {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		raw := m.Raws[name]
		if raw.Data == "" && raw.Object == "" {
			continue
		}
		files := m.RawFiles[name]
		if len(files) == 0 {
			return fmt.Errorf("%w: raw %s lists no file", data.ErrObjectFilesRefused, name)
		}
		objectID, _, _ := orchestration.ParseObjectFileURL(files[0].URL)
		var objectName, state, lifecycle string
		var dropped bool
		var list sql.NullString
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(name,''),state,lifecycle,dropped_at IS NOT NULL,manifest FROM data_objects WHERE id=$1 AND project_scope_id=$2`, objectID, projectID).
			Scan(&objectName, &state, &lifecycle, &dropped, &list)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: raw %s: the project has no object %s", data.ErrObjectFilesRefused, name, objectID)
		}
		if err != nil {
			return err
		}
		switch {
		case raw.Data != "" && objectName != raw.Data:
			return fmt.Errorf("%w: raw %s: object %s is %q, not data %s", data.ErrObjectFilesRefused, name, objectID, objectName, raw.Data)
		case state != "packed" || lifecycle != data.LifecycleDurable || dropped:
			return fmt.Errorf("%w: raw %s: object %s is not packed durable data", data.ErrObjectFilesRefused, name, objectID)
		case !list.Valid:
			return fmt.Errorf("%w: raw %s: the file list of object %s is not read yet (kairo project apply reads it first)", data.ErrObjectFilesRefused, name, objectID)
		}
		listed, err := data.ParseObjectFiles(list.String)
		if err != nil {
			return err
		}
		byPath := make(map[string]data.ObjectFile, len(listed))
		for _, f := range listed {
			byPath[f.Path] = f
		}
		for _, f := range files {
			got, ok := byPath[f.Name]
			if !ok || got.Bytes != f.Size || got.SHA256 != f.SHA256 {
				return fmt.Errorf("%w: raw %s: %s is not a file of object %s as its pack lists it", data.ErrObjectFilesRefused, name, f.Name, objectID)
			}
		}
	}
	return nil
}
