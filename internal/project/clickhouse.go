// Package project maintains the ClickHouse view of the Postgres source of truth.
package project

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

//go:embed chmigrations/*.sql
var chMigrations embed.FS

// OpenClickHouse connects using a DSN of the form clickhouse://host:port/database, creating
// the database if needed.
func OpenClickHouse(ctx context.Context, dsn string) (driver.Conn, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse clickhouse dsn: %w", err)
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "" {
		db = "default"
	}
	opts := func(database string) *clickhouse.Options {
		o := &clickhouse.Options{
			Addr:         []string{u.Host},
			Auth:         clickhouse.Auth{Database: database, Username: "default"},
			DialTimeout:  5 * time.Second,
			MaxOpenConns: 16,
			Settings:     clickhouse.Settings{"max_execution_time": 60},
		}
		if u.User != nil {
			o.Auth.Username = u.User.Username()
			o.Auth.Password, _ = u.User.Password()
		}
		return o
	}
	if db != "default" {
		boot, err := clickhouse.Open(opts("default"))
		if err != nil {
			return nil, err
		}
		err = boot.Exec(ctx, "CREATE DATABASE IF NOT EXISTS "+quoteIdent(db))
		boot.Close()
		if err != nil {
			return nil, fmt.Errorf("create clickhouse database: %w", err)
		}
	}
	conn, err := clickhouse.Open(opts(db))
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(ctx); err != nil {
		conn.Close()
		return nil, fmt.Errorf("ping clickhouse: %w", err)
	}
	return conn, nil
}

// MigrateClickHouse applies idempotent DDL (every statement is IF NOT EXISTS). Changing the
// ORDER BY of an existing table is not a migration: it is a rebuild into a new table.
func MigrateClickHouse(ctx context.Context, conn driver.Conn) error {
	names, err := fs.Glob(chMigrations, "chmigrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, n := range names {
		b, err := chMigrations.ReadFile(n)
		if err != nil {
			return err
		}
		for _, stmt := range splitSQL(string(b)) {
			if err := conn.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("%s: %w", n, err)
			}
		}
	}
	return nil
}

func splitSQL(s string) []string {
	var out []string
	var lines []string
	for _, l := range strings.Split(s, "\n") {
		if strings.HasPrefix(strings.TrimSpace(l), "--") {
			continue
		}
		lines = append(lines, l)
	}
	for _, st := range strings.Split(strings.Join(lines, "\n"), ";") {
		if st = strings.TrimSpace(st); st != "" {
			out = append(out, st)
		}
	}
	return out
}

func quoteIdent(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
