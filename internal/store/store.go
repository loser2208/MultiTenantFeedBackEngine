// Package store owns the Postgres connection pool and schema migrations.
package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Open creates a pool with a per-statement timeout so a stuck query can't pin a
// connection forever.
func Open(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.MinConns = 2
	cfg.MaxConnIdleTime = 5 * time.Minute
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	if _, ok := cfg.ConnConfig.RuntimeParams["statement_timeout"]; !ok {
		cfg.ConnConfig.RuntimeParams["statement_timeout"] = "30000"
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "tributary"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return pool, nil
}

// Migrate applies embedded migrations in filename order, each in its own transaction,
// recording them in schema_migrations. An advisory lock serialises concurrent migrators.
func Migrate(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(7177001)`); err != nil {
		return nil, err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(7177001)`)

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return nil, err
	}
	names, err := fs.Glob(migrationsFS, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var applied []string
	for _, path := range names {
		name := strings.TrimPrefix(path, "migrations/")
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name=$1)`, name).Scan(&exists); err != nil {
			return nil, err
		}
		if exists {
			continue
		}
		sqlBytes, err := migrationsFS.ReadFile(path)
		if err != nil {
			return nil, err
		}
		err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES ($1)`, name)
			return err
		})
		if err != nil {
			return applied, fmt.Errorf("migration %s: %w", name, err)
		}
		applied = append(applied, name)
	}
	return applied, nil
}

// TryLeader takes a session-level advisory lock on a dedicated connection. ok=false means
// another process leads. While leading, a watchdog pings the lock's connection: a session
// advisory lock dies with its session (network blip, pg_terminate_backend, failover), and
// then another replica may take over, so lctx is cancelled and the caller must stop
// leading. release must always be called.
func TryLeader(ctx context.Context, pool *pgxpool.Pool, key int64) (lctx context.Context, release func(), ok bool, err error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&ok); err != nil {
		conn.Release()
		return nil, nil, false, err
	}
	if !ok {
		conn.Release()
		return nil, nil, false, nil
	}
	lctx, cancel := context.WithCancel(ctx)
	stop := make(chan struct{})
	watchdogDone := make(chan struct{})
	go func() {
		defer close(watchdogDone)
		t := time.NewTicker(LeaderCheckInterval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-lctx.Done():
				return
			case <-t.C:
			}
			pctx, pcancel := context.WithTimeout(context.Background(), LeaderCheckInterval)
			var held bool
			err := conn.QueryRow(pctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
				AND pid = pg_backend_pid() AND granted AND ((classid::bigint << 32) | objid::bigint) = $1)`, key).Scan(&held)
			pcancel()
			if err != nil || !held {
				cancel() // leadership lost (or unknowable): stop acting as leader
				return
			}
		}
	}()
	return lctx, func() {
		lost := lctx.Err() != nil && ctx.Err() == nil // cancelled by the watchdog, not by shutdown
		close(stop)
		<-watchdogDone
		cancel()
		if !lost {
			conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, key)
			conn.Release()
			return
		}
		// The session may be broken: don't return a suspect connection to the pool.
		conn.Hijack().Close(context.Background())
	}, true, nil
}

// LeaderCheckInterval is how often a leader verifies it still holds its lock.
var LeaderCheckInterval = 2 * time.Second

// Leader lock keys.
const (
	LockClassifier int64 = 7177101
	LockProjector  int64 = 7177102
	LockJanitor    int64 = 7177103
)

// ResetForTests truncates every data table. Only for tests and experiments.
func ResetForTests(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `TRUNCATE tenants, taxonomies, attribute_registry, tenant_budget, inbox, imports,
		queue_groups, queue_messages, dead_letters, records, record_sync, classifications,
		classify_cache, llm_ledger RESTART IDENTITY CASCADE`)
	return err
}
