// Package pipeline applies queued events to the Postgres source of truth.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/model"
	"tributary/internal/obs"
)

// Outcome of applying one event.
type Outcome string

const (
	Applied   Outcome = "applied"   // state changed
	Tombstone Outcome = "tombstone" // state changed to deleted
	Noop      Outcome = "noop"      // newer version, identical state: version advanced, no side effects
	Stale     Outcome = "stale"     // version <= stored version: ignored (I2/I3)
)

// Applier applies canonical events with the version guard.
type Applier struct {
	Registry *Registry
	Metrics  *obs.Metrics // optional
}

type current struct {
	v           model.Version
	stateHash   string
	contentHash string
	deleted     bool
}

// Apply writes ev into records/record_sync inside tx. It is safe under redelivery,
// duplication and reordering: the stored state converges to the max-version event (I2),
// and a tombstone is never overwritten by an older write (I3).
func (a *Applier) Apply(ctx context.Context, tx pgx.Tx, ev *model.FeedbackEvent) (Outcome, error) {
	ev = normalise(ev)
	s, n, b, conflicts := a.splitAttrs(ctx, tx, ev)
	if a.Metrics != nil {
		for _, attr := range conflicts {
			a.Metrics.TypeConflicts.WithLabelValues(ev.TenantID, attr).Inc()
		}
	}
	contentHash := model.ContentHash(ev.Text)
	stateHash := model.StateHash(ev)
	recordID := ev.RecordID()

	for attempt := 0; attempt < 2; attempt++ {
		var cur current
		err := tx.QueryRow(ctx, `
			SELECT v_ts, v_tb, state_hash, content_hash, deleted
			FROM records WHERE tenant_id = $1 AND record_id = $2 FOR UPDATE`,
			ev.TenantID, recordID).Scan(&cur.v.TS, &cur.v.TB, &cur.stateHash, &cur.contentHash, &cur.deleted)
		if errors.Is(err, pgx.ErrNoRows) {
			tag, err := tx.Exec(ctx, `
				INSERT INTO records (tenant_id, record_id, source, external_id, v_ts, v_tb, deleted, text, author,
				                     created_at, attrs_s, attrs_n, attrs_b, content_hash, state_hash, ingested_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
				ON CONFLICT (tenant_id, record_id) DO NOTHING`,
				ev.TenantID, recordID, string(ev.Source), ev.ExternalID, ev.Version.TS, ev.Version.TB, ev.Deleted,
				ev.Text, ev.Author, ev.CreatedAt, s, n, b, contentHash, stateHash, ev.ReceivedAt)
			if err != nil {
				return "", fmt.Errorf("insert record: %w", err)
			}
			if tag.RowsAffected() == 0 {
				continue // lost a race with a concurrent insert (e.g. a zombie); re-read under lock
			}
			state, pendingSince := "pending", "now()"
			if ev.Deleted {
				state, pendingSince = "none", "NULL"
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO record_sync (tenant_id, record_id, row_rev, dirty, dirty_since, classify_state, pending_since)
				VALUES ($1, $2, 1, true, now(), $3, `+pendingSince+`)`, ev.TenantID, recordID, state); err != nil {
				return "", fmt.Errorf("insert record_sync: %w", err)
			}
			if ev.Deleted {
				return Tombstone, nil
			}
			return Applied, nil
		}
		if err != nil {
			return "", fmt.Errorf("read record: %w", err)
		}

		if !cur.v.Less(ev.Version) {
			return Stale, nil
		}
		if cur.stateHash == stateHash {
			// Same state at a newer version: the version MUST still advance, otherwise a late
			// event with a version between the two could be applied over the newer state.
			if _, err := tx.Exec(ctx, `UPDATE records SET v_ts = $3, v_tb = $4 WHERE tenant_id = $1 AND record_id = $2`,
				ev.TenantID, recordID, ev.Version.TS, ev.Version.TB); err != nil {
				return "", fmt.Errorf("advance version: %w", err)
			}
			return Noop, nil
		}

		contentChanged := cur.contentHash != contentHash || cur.deleted != ev.Deleted
		// Full-snapshot replace (never merge): attrs maps are replaced together so a key can't
		// linger under two type suffixes and out-of-order partial updates can't lose keys.
		// created_at is write-once: it is part of the ClickHouse sort key.
		_, err = tx.Exec(ctx, `
			UPDATE records SET
				v_ts = $3, v_tb = $4, deleted = $5, text = $6, author = $7,
				attrs_s = $8, attrs_n = $9, attrs_b = $10, content_hash = $11, state_hash = $12,
				ingested_at = $13, updated_at = now(),
				category               = CASE WHEN $14 THEN '' ELSE category END,
				sentiment              = CASE WHEN $14 THEN '' ELSE sentiment END,
				confidence             = CASE WHEN $14 THEN 0 ELSE confidence END,
				class_content_hash     = CASE WHEN $14 THEN '' ELSE class_content_hash END,
				class_taxonomy_version = CASE WHEN $14 THEN 0 ELSE class_taxonomy_version END,
				classified_at          = CASE WHEN $14 THEN NULL ELSE classified_at END
			WHERE tenant_id = $1 AND record_id = $2 AND (v_ts, v_tb) < ($3, $4)`,
			ev.TenantID, recordID, ev.Version.TS, ev.Version.TB, ev.Deleted, ev.Text, ev.Author,
			s, n, b, contentHash, stateHash, ev.ReceivedAt, contentChanged)
		if err != nil {
			return "", fmt.Errorf("update record: %w", err)
		}
		_, err = tx.Exec(ctx, `
			UPDATE record_sync SET
				row_rev = row_rev + 1,
				dirty_since = CASE WHEN dirty THEN dirty_since ELSE now() END,
				dirty = true,
				classify_state    = CASE WHEN $3 THEN 'none' WHEN $4 THEN 'pending' ELSE classify_state END,
				pending_since     = CASE WHEN $3 THEN NULL WHEN $4 THEN now() ELSE pending_since END,
				claimed_until     = CASE WHEN $3 OR $4 THEN NULL ELSE claimed_until END,
				classify_attempts = CASE WHEN $3 OR $4 THEN 0 ELSE classify_attempts END
			WHERE tenant_id = $1 AND record_id = $2`,
			ev.TenantID, recordID, ev.Deleted, contentChanged)
		if err != nil {
			return "", fmt.Errorf("update record_sync: %w", err)
		}
		if ev.Deleted {
			return Tombstone, nil
		}
		return Applied, nil
	}
	return "", errors.New("apply: record insert race did not resolve")
}

// normalise erases content from tombstones (deletion must actually delete) and fills defaults.
func normalise(ev *model.FeedbackEvent) *model.FeedbackEvent {
	if !ev.Deleted {
		return ev
	}
	c := *ev
	c.Text, c.Author, c.Attrs = "", "", nil
	return &c
}

// splitAttrs stores each value under its observed type (I9) and reports registry mismatches.
func (a *Applier) splitAttrs(ctx context.Context, tx pgx.Tx, ev *model.FeedbackEvent) (s map[string]string, n map[string]float64, b map[string]bool, conflicts []string) {
	s, n, b = map[string]string{}, map[string]float64{}, map[string]bool{}
	var declared map[string]model.AttrKind
	if a.Registry != nil && len(ev.Attrs) > 0 {
		declared = a.Registry.Get(ctx, tx, ev.TenantID)
	}
	for k, v := range ev.Attrs {
		if want, ok := declared[k]; ok && want != v.Kind {
			conflicts = append(conflicts, k)
		}
		switch v.Kind {
		case model.AttrString:
			s[k] = v.S
		case model.AttrNumber:
			n[k] = v.N
		case model.AttrBool:
			b[k] = v.B
		}
	}
	return s, n, b, conflicts
}

// Registry caches each tenant's declared attribute types.
type Registry struct {
	TTL time.Duration
	mu  sync.Mutex
	m   map[string]regEntry
}

type regEntry struct {
	at    time.Time
	types map[string]model.AttrKind
}

func NewRegistry(ttl time.Duration) *Registry { return &Registry{TTL: ttl, m: map[string]regEntry{}} }

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (r *Registry) Get(ctx context.Context, q querier, tenant string) map[string]model.AttrKind {
	r.mu.Lock()
	e, ok := r.m[tenant]
	r.mu.Unlock()
	if ok && time.Since(e.at) < r.TTL {
		return e.types
	}
	types := map[string]model.AttrKind{}
	rows, err := q.Query(ctx, `SELECT name, declared_type FROM attribute_registry WHERE tenant_id = $1`, tenant)
	if err != nil {
		return e.types // keep serving the stale copy on error
	}
	for rows.Next() {
		var name, typ string
		if rows.Scan(&name, &typ) == nil {
			if k, ok := model.ParseAttrKind(typ); ok {
				types[name] = k
			}
		}
	}
	rows.Close()
	r.mu.Lock()
	r.m[tenant] = regEntry{at: time.Now(), types: types}
	r.mu.Unlock()
	return types
}

var _ querier = (*pgxpool.Pool)(nil)
