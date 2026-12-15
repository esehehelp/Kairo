package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"kairo/internal/store/selectors"
)

var ErrSecret = errors.New("secret")

const (
	secretFilesMax   = 64
	secretBytesMax   = 1 << 20
	launchSecretsMax = 8 << 20
)

type Secret struct {
	Name      string   `json:"name"`
	Projects  []string `json:"projects"`
	Files     int      `json:"files"`
	Bytes     int64    `json:"bytes"`
	CreatedAt string   `json:"created_at"`
	UpdatedAt string   `json:"updated_at"`
	UpdatedBy string   `json:"updated_by"`
}

func ParseSecretKey(body []byte) ([]byte, error) {
	text := strings.TrimSpace(string(body))
	if k, err := hex.DecodeString(text); err == nil && len(k) == 32 {
		return k, nil
	}
	if k, err := base64.StdEncoding.DecodeString(text); err == nil && len(k) == 32 {
		return k, nil
	}
	if len(body) == 32 && !printable(body) {
		return append([]byte(nil), body...), nil
	}
	return nil, errors.New("a secrets key is 32 random bytes: raw (from /dev/urandom), 64 hex digits, or base64; text of any other form is refused")
}

func printable(body []byte) bool {
	for _, b := range body {
		if b < 0x20 || b > 0x7e {
			return false
		}
	}
	return true
}

func (s *Store) SetSecretKey(key []byte) { s.secretKey = append([]byte(nil), key...) }

func secretKeyID(key []byte) string {
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:8])
}

const secretDepthMax = 4

func validSecretFile(name string) bool {
	if name == "" || len(name) > 255 || strings.ContainsAny(name, "\\\x00") {
		return false
	}
	parts := strings.Split(name, "/")
	if len(parts) > secretDepthMax {
		return false
	}
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || len(part) > 128 || strings.TrimSpace(part) != part {
			return false
		}
	}
	return true
}

func checkSecretFiles(files map[string][]byte) (int64, error) {
	if len(files) == 0 || len(files) > secretFilesMax {
		return 0, fmt.Errorf("%w: %d files, 1 to %d", ErrSecret, len(files), secretFilesMax)
	}
	var total int64
	for name, body := range files {
		if !validSecretFile(name) {
			return 0, fmt.Errorf("%w: file name %q", ErrSecret, name)
		}
		total += int64(len(body))
	}
	if total > secretBytesMax {
		return 0, fmt.Errorf("%w: %d bytes, at most %d", ErrSecret, total, secretBytesMax)
	}
	return total, nil
}

func (s *Store) sealSecret(name string, files map[string][]byte) (string, error) {
	if len(s.secretKey) != 32 {
		return "", fmt.Errorf("%w: the daemon has no secrets_key_file", ErrSecret)
	}
	block, err := aes.NewCipher(s.secretKey)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	plain, err := json.Marshal(files)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, plain, []byte("kairo-secret:"+name))), nil
}

func (s *Store) openSealed(name, sealed, keyID string) (map[string][]byte, error) {
	if len(s.secretKey) != 32 {
		return nil, fmt.Errorf("%w: the daemon has no secrets_key_file", ErrSecret)
	}
	if keyID != secretKeyID(s.secretKey) {
		return nil, fmt.Errorf("%w: secret %s was sealed with another key than the daemon's secrets_key_file", ErrSecret, name)
	}
	raw, err := base64.StdEncoding.DecodeString(sealed)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(s.secretKey)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(raw) < gcm.NonceSize() {
		return nil, fmt.Errorf("%w: secret %s is damaged", ErrSecret, name)
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], []byte("kairo-secret:"+name))
	if err != nil {
		return nil, fmt.Errorf("%w: secret %s does not open with the daemon's key", ErrSecret, name)
	}
	var files map[string][]byte
	if err := json.Unmarshal(plain, &files); err != nil {
		return nil, err
	}
	return files, nil
}

func normalizeSecretProjects(projects []string) ([]string, error) {
	var out []string
	for _, p := range projects {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: name the projects that may use it", ErrSecret)
	}
	slices.Sort(out)
	return out, nil
}

func (s *Store) PutSecret(ctx context.Context, name string, projects []string, files map[string][]byte, actor string) (Secret, error) {
	if !selectors.ValidSecretName(name) {
		return Secret{}, fmt.Errorf("%w: name %q: lowercase letters, digits, '.', '_' or '-', a letter or digit first, at most 63", ErrSecret, name)
	}
	projects, err := normalizeSecretProjects(projects)
	if err != nil {
		return Secret{}, err
	}
	total, err := checkSecretFiles(files)
	if err != nil {
		return Secret{}, err
	}
	sealed, err := s.sealSecret(name, files)
	if err != nil {
		return Secret{}, err
	}
	projectsJSON, _ := json.Marshal(projects)
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return Secret{}, err
	}
	defer tx.Rollback()
	t := now()
	if _, err := tx.ExecContext(ctx, `INSERT INTO secrets(name,projects_json,sealed,key_id,files,bytes,created_at,updated_at,updated_by) VALUES($1,$2,$3,$4,$5,$6,$7,$7,$8)
		ON CONFLICT(name) DO UPDATE SET projects_json=excluded.projects_json,sealed=excluded.sealed,key_id=excluded.key_id,files=excluded.files,bytes=excluded.bytes,updated_at=excluded.updated_at,updated_by=excluded.updated_by`,
		name, string(projectsJSON), sealed, secretKeyID(s.secretKey), len(files), total, t, actor); err != nil {
		return Secret{}, err
	}
	moved, err := resplitWaitingSecretsTx(ctx, tx)
	if err != nil {
		return Secret{}, err
	}
	if err := appendCoordinationEventTx(ctx, tx, "secret_put", nil, "secret", name, nil, map[string]any{"projects": projects, "files": len(files), "bytes": total, "by": actor, "waiting_resplit": moved}); err != nil {
		return Secret{}, err
	}
	if err := tx.Commit(); err != nil {
		return Secret{}, err
	}
	return s.secret(ctx, name)
}

func (s *Store) secret(ctx context.Context, name string) (Secret, error) {
	var sec Secret
	var projects string
	err := s.db.QueryRowContext(ctx, `SELECT name,projects_json,files,bytes,created_at,updated_at,updated_by FROM secrets WHERE name=$1`, name).
		Scan(&sec.Name, &projects, &sec.Files, &sec.Bytes, &sec.CreatedAt, &sec.UpdatedAt, &sec.UpdatedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return Secret{}, fmt.Errorf("%w: secret %s", ErrNotFound, name)
	}
	if err != nil {
		return Secret{}, err
	}
	_ = json.Unmarshal([]byte(projects), &sec.Projects)
	return sec, nil
}

func (s *Store) ListSecrets(ctx context.Context) ([]Secret, error) {
	out := []Secret{}
	err := eachRow(ctx, s.db, `SELECT name,projects_json,files,bytes,created_at,updated_at,updated_by FROM secrets ORDER BY name`, nil, func(rows *sql.Rows) error {
		var sec Secret
		var projects string
		if err := rows.Scan(&sec.Name, &projects, &sec.Files, &sec.Bytes, &sec.CreatedAt, &sec.UpdatedAt, &sec.UpdatedBy); err != nil {
			return err
		}
		_ = json.Unmarshal([]byte(projects), &sec.Projects)
		out = append(out, sec)
		return nil
	})
	return out, err
}

func (s *Store) RemoveSecret(ctx context.Context, name, actor string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `DELETE FROM secrets WHERE name=$1`, name)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: secret %s", ErrNotFound, name)
	}
	moved, err := resplitWaitingSecretsTx(ctx, tx)
	if err != nil {
		return err
	}
	if err := appendCoordinationEventTx(ctx, tx, "secret_removed", nil, "secret", name, nil, map[string]any{"by": actor, "waiting_resplit": moved}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) openSecretTx(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, name, project string) (map[string][]byte, bool, error) {
	var sealed, keyID, projects string
	err := q.QueryRowContext(ctx, `SELECT sealed,key_id,projects_json FROM secrets WHERE name=$1`, name).Scan(&sealed, &keyID, &projects)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var allowed []string
	_ = json.Unmarshal([]byte(projects), &allowed)
	if !slices.Contains(allowed, project) {
		return nil, true, fmt.Errorf("%w: project %s may not use secret %s (it is for %s)", ErrSecret, project, name, strings.Join(allowed, ", "))
	}
	files, err := s.openSealed(name, sealed, keyID)
	return files, true, err
}

func projectNameTx(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, projectScopeID string) (string, error) {
	var name string
	err := q.QueryRowContext(ctx, `SELECT external_key FROM coordination_scopes WHERE id=$1 AND kind='project'`, projectScopeID).Scan(&name)
	return name, err
}

func heldSecretsTx(ctx context.Context, tx *sql.Tx) (map[string]bool, error) {
	out := map[string]bool{}
	err := eachRow(ctx, tx, `SELECT name FROM secrets`, nil, func(rows *sql.Rows) error {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		out[name] = true
		return nil
	})
	return out, err
}

func splitSelectorSecretsTx(ctx context.Context, tx *sql.Tx, selector json.RawMessage) (json.RawMessage, bool, error) {
	if len(selectors.Secrets(selector)) == 0 && len(selectors.Delivered(selector)) == 0 {
		return selector, false, nil
	}
	held, err := heldSecretsTx(ctx, tx)
	if err != nil {
		return nil, false, err
	}
	return selectors.SplitSecrets(selector, func(name string) bool { return held[name] })
}

func resplitWaitingSecretsTx(ctx context.Context, tx *sql.Tx) (int, error) {
	type waiting struct{ id, selector string }
	var list []waiting
	err := eachRow(ctx, tx, `SELECT e.id,e.executor_selector_json FROM execution_requests e
		WHERE e.state='waiting' AND e.executor_selector_json LIKE '%secrets%'
		AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.execution_id=e.id AND l.state!='released')`, nil, func(rows *sql.Rows) error {
		var w waiting
		if err := rows.Scan(&w.id, &w.selector); err != nil {
			return err
		}
		list = append(list, w)
		return nil
	})
	if err != nil {
		return 0, err
	}
	if len(list) == 0 {
		return 0, nil
	}
	held, err := heldSecretsTx(ctx, tx)
	if err != nil {
		return 0, err
	}
	moved := 0
	for _, w := range list {
		next, changed, err := selectors.SplitSecrets(json.RawMessage(w.selector), func(name string) bool { return held[name] })
		if err != nil {
			return moved, err
		}
		if !changed {
			continue
		}
		result, err := tx.ExecContext(ctx, `UPDATE execution_requests SET executor_selector_json=$1 WHERE id=$2 AND state='waiting' AND executor_selector_json=$3`, string(next), w.id, w.selector)
		if err != nil {
			return moved, err
		}
		if n, _ := result.RowsAffected(); n == 1 {
			moved++
		}
	}
	return moved, nil
}

func (s *Store) launchSecretsTx(ctx context.Context, tx *sql.Tx, executionID, projectScopeID string) (map[string]map[string][]byte, error) {
	var selector string
	if err := tx.QueryRowContext(ctx, `SELECT executor_selector_json FROM execution_requests WHERE id=$1`, executionID).Scan(&selector); err != nil {
		return nil, err
	}
	names := selectors.Delivered(json.RawMessage(selector))
	if len(names) == 0 {
		return nil, nil
	}
	project, err := projectNameTx(ctx, tx, projectScopeID)
	if err != nil {
		return nil, err
	}
	out := map[string]map[string][]byte{}
	var total int
	for _, name := range names {
		files, found, err := s.openSecretTx(ctx, tx, name, project)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("%w: secret %s is no longer held by the daemon", ErrSecret, name)
		}
		for _, body := range files {
			total += len(body)
		}
		if total > launchSecretsMax {
			return nil, fmt.Errorf("%w: the secrets named come to more than %d bytes", ErrSecret, launchSecretsMax)
		}
		out[name] = files
	}
	return out, nil
}

func (s *Store) secretKeyIDOrEmpty() string {
	if len(s.secretKey) != 32 {
		return ""
	}
	return secretKeyID(s.secretKey)
}

func secretWaitTx(ctx context.Context, tx *sql.Tx, keyID string, c *planCandidate) (string, error) {
	names := selectors.Delivered(json.RawMessage(c.selectorJSON))
	if len(names) == 0 {
		return "", nil
	}
	if keyID == "" {
		return fmt.Sprintf("secrets %s are held by the daemon, which has no secrets_key_file to open them", strings.Join(names, ", ")), nil
	}
	project, err := projectNameTx(ctx, tx, c.execution.ProjectScopeID)
	if err != nil {
		return "", err
	}
	held := map[string]bool{}
	var problems []string
	var total int64
	err = eachRow(ctx, tx, `SELECT name,key_id,projects_json,bytes FROM secrets WHERE name=ANY($1::text[])`, []any{names}, func(rows *sql.Rows) error {
		var name, id, projects string
		var size int64
		if err := rows.Scan(&name, &id, &projects, &size); err != nil {
			return err
		}
		held[name] = true
		total += size
		var allowed []string
		_ = json.Unmarshal([]byte(projects), &allowed)
		switch {
		case id != keyID:
			problems = append(problems, fmt.Sprintf("secret %s was sealed with another key than the daemon's secrets_key_file", name))
		case !slices.Contains(allowed, project):
			problems = append(problems, fmt.Sprintf("project %s may not use secret %s", project, name))
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	for _, name := range names {
		if !held[name] {
			problems = append(problems, fmt.Sprintf("secret %s is no longer held by the daemon", name))
		}
	}
	if total > launchSecretsMax {
		problems = append(problems, fmt.Sprintf("the secrets named come to %d bytes, more than the %d a launch carries", total, launchSecretsMax))
	}
	slices.Sort(problems)
	return strings.Join(problems, "; "), nil
}
