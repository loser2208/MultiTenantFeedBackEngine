// Package testutil connects integration tests to the local Postgres/ClickHouse started by
// scripts/dev-up.sh. Tests skip (not fail) when the databases are not reachable, unless
// TRIBUTARY_REQUIRE_DB=1 (used in CI) makes absence an error.
package testutil

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/project"
	"tributary/internal/store"
)

var (
	migrateOnce sync.Once
	migrateErr  error
	// pgMu serialises tests that reset the shared test database. Packages run as separate
	// processes, so `go test -p 1` is used by `make test` as well.
	pgMu sync.Mutex
)

func PGDSN() string {
	if v := os.Getenv("TRIBUTARY_TEST_PG_DSN"); v != "" {
		return v
	}
	return "postgres://tributary@127.0.0.1:55432/tributary_test?sslmode=disable"
}

func CHDSN() string {
	if v := os.Getenv("TRIBUTARY_TEST_CH_DSN"); v != "" {
		return v
	}
	return "clickhouse://127.0.0.1:59000/tributary_test"
}

func skipOrFail(t testing.TB, format string, args ...any) {
	t.Helper()
	if os.Getenv("TRIBUTARY_REQUIRE_DB") == "1" {
		t.Fatalf(format, args...)
	}
	t.Skipf(format, args...)
}

// PG returns a migrated, truncated pool for the test database.
func PG(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := store.Open(ctx, PGDSN(), 40)
	if err != nil {
		skipOrFail(t, "postgres not available (run scripts/dev-up.sh): %v", err)
	}
	migrateOnce.Do(func() { _, migrateErr = store.Migrate(ctx, pool) })
	if migrateErr != nil {
		t.Fatalf("migrate: %v", migrateErr)
	}
	pgMu.Lock()
	if err := store.ResetForTests(ctx, pool); err != nil {
		pgMu.Unlock()
		t.Fatalf("reset: %v", err)
	}
	t.Cleanup(func() { pool.Close(); pgMu.Unlock() })
	return pool
}

var chMigrateOnce sync.Once
var chMigrateErr error

// CH returns a ClickHouse connection to the test database with an empty feedback table.
func CH(t testing.TB) driver.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := project.OpenClickHouse(ctx, CHDSN())
	if err != nil {
		skipOrFail(t, "clickhouse not available (run scripts/dev-up.sh): %v", err)
	}
	chMigrateOnce.Do(func() { chMigrateErr = project.MigrateClickHouse(ctx, conn) })
	if chMigrateErr != nil {
		t.Fatalf("migrate clickhouse: %v", chMigrateErr)
	}
	if err := conn.Exec(ctx, "TRUNCATE TABLE feedback"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}
