// Package tenant manages tenants, API keys, taxonomies, attribute registries and budgets.
package tenant

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrNotFound = errors.New("tenant not found")

type Tenant struct {
	ID                 string
	Name               string
	APIKeyHash         string
	SlackSigningSecret string
	IngestRPS          float64
	IngestBurst        int
	TaxonomyVersion    int
}

// Category is one node of a tenant's (flat) taxonomy.
type Category struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type Taxonomy struct {
	Version    int
	Categories []Category
}

// Store reads tenants with a short-lived cache (hot path: every ingest request).
type Store struct {
	Pool *pgxpool.Pool
	TTL  time.Duration

	mu    sync.Mutex
	cache map[string]cached
}

type cached struct {
	t  *Tenant
	at time.Time
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{Pool: pool, TTL: 5 * time.Second, cache: map[string]cached{}}
}

func (s *Store) Get(ctx context.Context, id string) (*Tenant, error) {
	s.mu.Lock()
	c, ok := s.cache[id]
	s.mu.Unlock()
	if ok && time.Since(c.at) < s.TTL {
		return c.t, nil
	}
	t := &Tenant{}
	err := s.Pool.QueryRow(ctx, `
		SELECT id, name, api_key_hash, slack_signing_secret, ingest_rps, ingest_burst, taxonomy_version
		FROM tenants WHERE id = $1`, id).Scan(&t.ID, &t.Name, &t.APIKeyHash, &t.SlackSigningSecret,
		&t.IngestRPS, &t.IngestBurst, &t.TaxonomyVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.cache[id] = cached{t, time.Now()}
	s.mu.Unlock()
	return t, nil
}

// CheckKey compares a presented API key with the stored hash in constant time.
func (t *Tenant) CheckKey(key string) bool {
	h := sha256.Sum256([]byte(key))
	return subtle.ConstantTimeCompare([]byte(hex.EncodeToString(h[:])), []byte(t.APIKeyHash)) == 1
}

// CreateParams configures a new tenant.
type CreateParams struct {
	ID, Name           string
	SlackSigningSecret string
	IngestRPS          float64
	IngestBurst        int
	APIKey             string // optional; generated when empty
}

// Create inserts a tenant and returns its API key (only ever shown once).
func Create(ctx context.Context, pool *pgxpool.Pool, p CreateParams) (apiKey string, err error) {
	apiKey = p.APIKey
	if apiKey == "" {
		b := make([]byte, 24)
		if _, err := rand.Read(b); err != nil {
			return "", err
		}
		apiKey = "trb_" + hex.EncodeToString(b)
	}
	if p.IngestRPS <= 0 {
		p.IngestRPS = 200
	}
	if p.IngestBurst <= 0 {
		p.IngestBurst = 1000
	}
	h := sha256.Sum256([]byte(apiKey))
	_, err = pool.Exec(ctx, `
		INSERT INTO tenants (id, name, api_key_hash, slack_signing_secret, ingest_rps, ingest_burst)
		VALUES ($1, $2, $3, $4, $5, $6)`, p.ID, p.Name, hex.EncodeToString(h[:]), p.SlackSigningSecret, p.IngestRPS, p.IngestBurst)
	if err != nil {
		return "", fmt.Errorf("create tenant: %w", err)
	}
	return apiKey, nil
}

// SetTaxonomy stores a new taxonomy version and marks every live record pending
// re-classification (work is derived from state: no second queue to feed).
func SetTaxonomy(ctx context.Context, pool *pgxpool.Pool, tenantID string, cats []Category) (int, error) {
	if len(cats) == 0 {
		return 0, errors.New("taxonomy must have at least one category")
	}
	seen := map[string]bool{}
	for _, c := range cats {
		if c.Name == "" || seen[c.Name] {
			return 0, fmt.Errorf("invalid or duplicate category %q", c.Name)
		}
		seen[c.Name] = true
	}
	body, _ := json.Marshal(cats)
	var v int
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `UPDATE tenants SET taxonomy_version = taxonomy_version + 1 WHERE id = $1
			RETURNING taxonomy_version`, tenantID).Scan(&v); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO taxonomies (tenant_id, version, categories) VALUES ($1, $2, $3)`,
			tenantID, v, body); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			UPDATE record_sync s SET classify_state = 'pending', pending_since = now(), claimed_until = NULL, classify_attempts = 0
			FROM records r
			WHERE s.tenant_id = $1 AND r.tenant_id = s.tenant_id AND r.record_id = s.record_id
			  AND NOT r.deleted AND s.classify_state IN ('done', 'failed', 'none')`, tenantID)
		return err
	})
	return v, err
}

// GetTaxonomy returns the tenant's current taxonomy (Version 0 when none is set).
func GetTaxonomy(ctx context.Context, pool *pgxpool.Pool, tenantID string) (Taxonomy, error) {
	var tx Taxonomy
	var raw []byte
	err := pool.QueryRow(ctx, `
		SELECT t.version, t.categories FROM tenants tn
		JOIN taxonomies t ON t.tenant_id = tn.id AND t.version = tn.taxonomy_version
		WHERE tn.id = $1`, tenantID).Scan(&tx.Version, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return Taxonomy{}, nil
	}
	if err != nil {
		return tx, err
	}
	return tx, json.Unmarshal(raw, &tx.Categories)
}

// DeclareAttr records the expected type of a dynamic attribute.
func DeclareAttr(ctx context.Context, pool *pgxpool.Pool, tenantID, name, typ string) error {
	_, err := pool.Exec(ctx, `
		INSERT INTO attribute_registry (tenant_id, name, declared_type) VALUES ($1, $2, $3)
		ON CONFLICT (tenant_id, name) DO UPDATE SET declared_type = EXCLUDED.declared_type`, tenantID, name, typ)
	return err
}

// SetBudget sets this month's LLM budget and resumes records skipped for budget.
func SetBudget(ctx context.Context, pool *pgxpool.Pool, tenantID string, limitUSD float64) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO tenant_budget (tenant_id, month, limit_usd) VALUES ($1, date_trunc('month', now())::date, $2)
			ON CONFLICT (tenant_id) DO UPDATE SET limit_usd = EXCLUDED.limit_usd`, tenantID, limitUSD)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE record_sync SET classify_state = 'pending', pending_since = now(), claimed_until = NULL
			WHERE tenant_id = $1 AND classify_state = 'skipped_budget'`, tenantID)
		return err
	})
}

// List returns all tenant ids.
func List(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, `SELECT id FROM tenants ORDER BY id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
