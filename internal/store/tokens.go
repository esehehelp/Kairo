package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"kairo/internal/id"
)

var (
	ErrUnauthorized      = errors.New("valid token required")
	ErrOwnershipConflict = errors.New("object belongs to another node")
)

const (
	RoleAdmin  = "admin"
	RoleRead   = "read"
	RoleNode   = "node"
	RoleWorker = "worker"
)

const (
	TokenHuman = "human"
	TokenAgent = "agent"
)

const (
	ScopeCluster  = "cluster"
	ScopeProjects = "projects"
	ScopeServices = "services"
)

var scopeTarget = regexp.MustCompile(`^(\*|[A-Za-z0-9._-]{1,128})$`)

func ValidTokenScope(scope string) error {
	if scope == ScopeCluster {
		return nil
	}
	kind, target, ok := strings.Cut(scope, ":")
	if ok && (kind == ScopeProjects || kind == ScopeServices) && scopeTarget.MatchString(target) {
		return nil
	}
	return fmt.Errorf("token scope %q is none of cluster, projects:<project>|projects:*, services:<project>|services:*", scope)
}

func normalScopes(scopes *[]string) (*[]string, error) {
	if scopes == nil {
		return nil, nil
	}
	out := []string{}
	for _, scope := range *scopes {
		scope = strings.TrimSpace(scope)
		if err := ValidTokenScope(scope); err != nil {
			return nil, err
		}
		if !slices.Contains(out, scope) {
			out = append(out, scope)
		}
	}
	slices.Sort(out)
	return &out, nil
}

func encodeScopes(scopes *[]string) (*string, error) {
	if scopes == nil {
		return nil, nil
	}
	raw, err := json.Marshal(*scopes)
	if err != nil {
		return nil, err
	}
	text := string(raw)
	return &text, nil
}

func decodeScopes(raw *string) (*[]string, error) {
	if raw == nil {
		return nil, nil
	}
	scopes := []string{}
	if err := json.Unmarshal([]byte(*raw), &scopes); err != nil {
		return nil, fmt.Errorf("token scopes %q: %w", *raw, err)
	}
	return &scopes, nil
}

type APIToken struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	Role       string    `json:"role"`
	Kind       string    `json:"kind"`
	OnBehalfOf *string   `json:"on_behalf_of,omitempty"`
	NodeID     *string   `json:"node_id,omitempty"`
	Scopes     *[]string `json:"scopes,omitempty"`
	CreatedAt  string    `json:"created_at"`
	LastUsedAt *string   `json:"last_used_at,omitempty"`
	RevokedAt  *string   `json:"revoked_at,omitempty"`
}

type WorkerIdentity struct {
	AttemptID string
	LeaseID   string
	Epoch     int64
}

func (s *Store) CreateAPIToken(ctx context.Context, name, role, nodeID string) (APIToken, string, error) {
	return s.CreateAPITokenFor(ctx, name, role, nodeID, "")
}

func (s *Store) CreateAPITokenFor(ctx context.Context, name, role, nodeID, onBehalfOf string) (APIToken, string, error) {
	return s.CreateAPITokenScoped(ctx, name, role, nodeID, onBehalfOf, nil)
}

func (s *Store) CreateAPITokenScoped(ctx context.Context, name, role, nodeID, onBehalfOf string, scopes *[]string) (APIToken, string, error) {
	name, onBehalfOf = strings.TrimSpace(name), strings.TrimSpace(onBehalfOf)
	scopes, err := normalScopes(scopes)
	if err != nil {
		return APIToken{}, "", err
	}
	if scopes != nil && role == RoleNode {
		return APIToken{}, "", errors.New("a node token has no scopes")
	}
	encoded, err := encodeScopes(scopes)
	if err != nil {
		return APIToken{}, "", err
	}
	if onBehalfOf != "" && role == RoleNode {
		return APIToken{}, "", errors.New("a node token acts for no one")
	}
	if name == "" {
		return APIToken{}, "", errors.New("token name is required")
	}
	switch role {
	case RoleAdmin, RoleRead:
		if nodeID != "" {
			return APIToken{}, "", fmt.Errorf("a %s token is not bound to a node", role)
		}
	case RoleNode:
		if nodeID == "" {
			return APIToken{}, "", errors.New("a node token needs its node id")
		}
	default:
		return APIToken{}, "", fmt.Errorf("unknown token role %q (admin, read or node)", role)
	}
	token, hash, err := newSecret("kairo_" + role + "_")
	if err != nil {
		return APIToken{}, "", err
	}
	value := APIToken{ID: id.New("tok"), Name: name, Role: role, Kind: TokenHuman, Scopes: scopes, CreatedAt: now()}
	if nodeID != "" {
		value.NodeID = &nodeID
	}
	if onBehalfOf != "" {
		value.Kind, value.OnBehalfOf = TokenAgent, &onBehalfOf
	}
	_, err = s.exec(ctx, `INSERT INTO api_tokens(id,name,role,node_id,token_hash,created_at,kind,on_behalf_of,scopes) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, value.ID, value.Name, value.Role, value.NodeID, hash, value.CreatedAt, value.Kind, value.OnBehalfOf, encoded)
	if uniqueViolation(err) {
		return APIToken{}, "", fmt.Errorf("an active token named %q already exists", name)
	}
	if err != nil {
		return APIToken{}, "", err
	}
	return value, token, nil
}

func (s *Store) ListAPITokens(ctx context.Context) ([]APIToken, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,name,role,kind,on_behalf_of,node_id,scopes,created_at,last_used_at,revoked_at FROM api_tokens ORDER BY created_at,id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []APIToken{}
	for rows.Next() {
		var value APIToken
		var scopes *string
		if err := rows.Scan(&value.ID, &value.Name, &value.Role, &value.Kind, &value.OnBehalfOf, &value.NodeID, &scopes, &value.CreatedAt, &value.LastUsedAt, &value.RevokedAt); err != nil {
			return nil, err
		}
		if value.Scopes, err = decodeScopes(scopes); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

func (s *Store) SetAPITokenScopes(ctx context.Context, idOrName string, scopes *[]string) (APIToken, error) {
	scopes, err := normalScopes(scopes)
	if err != nil {
		return APIToken{}, err
	}
	encoded, err := encodeScopes(scopes)
	if err != nil {
		return APIToken{}, err
	}
	tx, err := s.beginUnlockedWrite(ctx)
	if err != nil {
		return APIToken{}, err
	}
	defer tx.Rollback()
	var value APIToken
	var raw *string
	err = tx.QueryRowContext(ctx, `UPDATE api_tokens SET scopes=$1 WHERE (id=$2 OR name=$2) AND revoked_at IS NULL AND role<>'node' RETURNING id,name,role,kind,on_behalf_of,node_id,scopes,created_at,last_used_at`, encoded, idOrName).
		Scan(&value.ID, &value.Name, &value.Role, &value.Kind, &value.OnBehalfOf, &value.NodeID, &raw, &value.CreatedAt, &value.LastUsedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return APIToken{}, fmt.Errorf("%w: no active admin or read token %q", ErrNotFound, idOrName)
	}
	if err != nil {
		return APIToken{}, err
	}
	if value.Scopes, err = decodeScopes(raw); err != nil {
		return APIToken{}, err
	}
	return value, tx.Commit()
}

func (s *Store) RevokeAPIToken(ctx context.Context, idOrName string) error {
	result, err := s.exec(ctx, `UPDATE api_tokens SET revoked_at=$1 WHERE (id=$2 OR name=$3) AND revoked_at IS NULL`, now(), idOrName, idOrName)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) AuthenticateAPIToken(ctx context.Context, token string) (APIToken, error) {
	if token == "" {
		return APIToken{}, ErrUnauthorized
	}
	var value APIToken
	var scopes *string
	err := s.db.QueryRowContext(ctx, `SELECT id,name,role,kind,on_behalf_of,node_id,scopes,created_at,last_used_at FROM api_tokens WHERE token_hash=$1 AND revoked_at IS NULL`, hashToken(token)).Scan(&value.ID, &value.Name, &value.Role, &value.Kind, &value.OnBehalfOf, &value.NodeID, &scopes, &value.CreatedAt, &value.LastUsedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return APIToken{}, ErrUnauthorized
	}
	if err != nil {
		return APIToken{}, err
	}
	if value.Scopes, err = decodeScopes(scopes); err != nil {
		return APIToken{}, err
	}
	t := time.Now().UTC()
	if value.LastUsedAt != nil {
		if used, err := time.Parse(time.RFC3339Nano, *value.LastUsedAt); err == nil && t.Sub(used) < time.Minute {
			return value, nil
		}
	}
	tx, err := s.beginUnlockedWrite(ctx)
	if err != nil {
		return APIToken{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE api_tokens SET last_used_at=$1 WHERE id=$2 AND revoked_at IS NULL AND (last_used_at IS NULL OR last_used_at::timestamptz<=$3::text::timestamptz)`, t.Format(time.RFC3339Nano), value.ID, t.Add(-time.Minute).Format(time.RFC3339Nano)); err != nil {
		return APIToken{}, err
	}
	if err = tx.Commit(); err != nil {
		return APIToken{}, err
	}
	return value, nil
}

func (s *Store) AuthenticateWorkerToken(ctx context.Context, token string) (WorkerIdentity, error) {
	if token == "" {
		return WorkerIdentity{}, ErrUnauthorized
	}
	var value WorkerIdentity
	var state string
	var attemptEpoch int64
	err := s.db.QueryRowContext(ctx, `SELECT t.attempt_id,t.lease_id,t.coordination_epoch,a.state,a.coordination_epoch FROM attempt_tokens t JOIN attempts a ON a.id=t.attempt_id WHERE t.token_hash=$1`, hashToken(token)).Scan(&value.AttemptID, &value.LeaseID, &value.Epoch, &state, &attemptEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return WorkerIdentity{}, ErrUnauthorized
	}
	if err != nil {
		return WorkerIdentity{}, err
	}
	if state == "quiesced" || state == "lost" || attemptEpoch != value.Epoch {
		return WorkerIdentity{}, ErrUnauthorized
	}
	return value, nil
}

func (s *Store) ExecutorNode(ctx context.Context, executorID string) (string, error) {
	return s.nodeOf(ctx, `SELECT node_id FROM executors WHERE id=$1`, executorID)
}

func (s *Store) ProviderNode(ctx context.Context, providerID string) (string, error) {
	return s.nodeOf(ctx, `SELECT node_id FROM resource_providers WHERE id=$1`, providerID)
}

func (s *Store) LeaseNode(ctx context.Context, leaseID string) (string, error) {
	return s.nodeOf(ctx, `SELECT x.node_id FROM leases l JOIN executors x ON x.id=l.executor_id WHERE l.id=$1`, leaseID)
}

func (s *Store) AttemptNode(ctx context.Context, attemptID string) (string, error) {
	return s.nodeOf(ctx, `SELECT x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.id=$1`, attemptID)
}

func (s *Store) nodeOf(ctx context.Context, query, key string) (string, error) {
	var nodeID string
	err := s.db.QueryRowContext(ctx, query, key).Scan(&nodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return nodeID, err
}
