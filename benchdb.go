// Package loadgen holds the evidence-producing tools: the API demo, the noisy-neighbour
// fairness experiment and the apply-throughput benchmark.
package loadgen

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/store"
)

// benchPool opens (creating if needed) a dedicated database next to the configured one.
// Experiments truncate every table, so they must never touch the serving database.
func benchPool(ctx context.Context, dsn, dbName string, maxConns int32) (*pgxpool.Pool, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, err
	}
	if strings.TrimPrefix(u.Path, "/") == dbName {
		return nil, fmt.Errorf("refusing to use %q: experiments need their own database", dbName)
	}
	admin, err := store.Open(ctx, dsn, 2)
	if err != nil {
		return nil, err
	}
	var exists bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, dbName).Scan(&exists); err != nil {
		admin.Close()
		return nil, err
	}
	if !exists {
		if _, err := admin.Exec(ctx, `CREATE DATABASE `+quoteIdent(dbName)); err != nil {
			admin.Close()
			return nil, err
		}
	}
	admin.Close()
	u.Path = "/" + dbName
	pool, err := store.Open(ctx, u.String(), maxConns)
	if err != nil {
		return nil, err
	}
	if _, err := store.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
