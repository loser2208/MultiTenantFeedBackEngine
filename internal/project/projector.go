package project

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/obs"
	"tributary/internal/store"
)

// Projector copies dirty records to ClickHouse (invariant I6).
//
// Protocol, per batch:
//  1. ONE statement reads record + sync row for up to Batch dirty records → a single snapshot,
//     so a row's content, classification and row_rev are mutually consistent.
//  2. Batched INSERT into ClickHouse. No Postgres locks are held across this call, so a slow
//     or down ClickHouse delays freshness but never blocks ingest/apply/classify.
//  3. Clear dirty only WHERE row_rev = the rev we inserted. If the record changed meanwhile,
//     it stays dirty and is projected again with its new rev.
//
// Crash between 2 and 3 → the same (record, row_rev) is inserted again; ReplacingMergeTree
// collapses identical versions. Concurrent projectors would be equally safe; a leader lock
// just avoids wasted work.
type Projector struct {
	Pool    *pgxpool.Pool
	CH      driver.Conn
	Metrics *obs.Metrics // optional
	Log     *slog.Logger
	Batch   int
	// Interval is the idle poll interval.
	Interval time.Duration
	// BeforeClear is a test hook to simulate a crash after the ClickHouse insert.
	BeforeClear func() error
}

type projRow struct {
	tenant, record, source, externalID, text, author, category, sentiment string
	createdAt, ingestedAt, updatedAt                                      time.Time
	classifiedAt                                                          *time.Time
	confidence                                                            float32
	taxonomyVersion                                                       int32
	attrsS                                                                map[string]string
	attrsN                                                                map[string]float64
	attrsB                                                                map[string]bool
	deleted                                                               bool
	rev                                                                   int64
}

// RunOnce projects one batch and returns how many rows it wrote.
func (p *Projector) RunOnce(ctx context.Context) (int, error) {
	batch := p.Batch
	if batch <= 0 {
		batch = 2000
	}
	rows, err := p.Pool.Query(ctx, `
		SELECT r.tenant_id, r.record_id, r.source, r.external_id, r.text, r.author, r.category, r.sentiment,
		       r.created_at, r.ingested_at, r.updated_at, r.classified_at, r.confidence, r.class_taxonomy_version,
		       r.attrs_s, r.attrs_n, r.attrs_b, r.deleted, s.row_rev
		FROM record_sync s JOIN records r USING (tenant_id, record_id)
		WHERE s.dirty
		ORDER BY s.dirty_since
		LIMIT $1`, batch)
	if err != nil {
		return 0, err
	}
	var got []projRow
	for rows.Next() {
		var r projRow
		if err := rows.Scan(&r.tenant, &r.record, &r.source, &r.externalID, &r.text, &r.author, &r.category, &r.sentiment,
			&r.createdAt, &r.ingestedAt, &r.updatedAt, &r.classifiedAt, &r.confidence, &r.taxonomyVersion,
			&r.attrsS, &r.attrsN, &r.attrsB, &r.deleted, &r.rev); err != nil {
			rows.Close()
			return 0, err
		}
		got = append(got, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(got) == 0 {
		return 0, nil
	}

	now := time.Now().UTC()
	// A backfill can span many months; the default max_partitions_per_insert_block (100)
	// would reject the whole batch and, retried forever, stall projection for every tenant.
	ictx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"max_partitions_per_insert_block": 0}))
	b, err := p.CH.PrepareBatch(ictx, `INSERT INTO feedback (tenant_id, record_id, created_at, source, external_id, text, author,
		category, sentiment, confidence, taxonomy_version, attrs_s, attrs_n, attrs_b, ingested_at, projected_at, row_rev, is_deleted)`)
	if err != nil {
		return 0, fmt.Errorf("prepare clickhouse batch: %w", err)
	}
	for _, r := range got {
		ab := make(map[string]uint8, len(r.attrsB))
		for k, v := range r.attrsB {
			if v {
				ab[k] = 1
			} else {
				ab[k] = 0
			}
		}
		del := uint8(0)
		if r.deleted {
			del = 1
		}
		if err := b.Append(r.tenant, r.record, r.createdAt.UTC(), r.source, r.externalID, r.text, r.author,
			r.category, r.sentiment, r.confidence, uint32(r.taxonomyVersion), r.attrsS, r.attrsN, ab,
			r.ingestedAt.UTC(), now, uint64(r.rev), del); err != nil {
			b.Abort()
			return 0, fmt.Errorf("append: %w", err)
		}
	}
	if err := b.Send(); err != nil {
		return 0, fmt.Errorf("clickhouse insert: %w", err)
	}
	if p.BeforeClear != nil {
		if err := p.BeforeClear(); err != nil {
			return 0, err
		}
	}

	tenants := make([]string, len(got))
	records := make([]string, len(got))
	revs := make([]int64, len(got))
	for i, r := range got {
		tenants[i], records[i], revs[i] = r.tenant, r.record, r.rev
	}
	if _, err := p.Pool.Exec(ctx, `
		UPDATE record_sync s SET dirty = false
		FROM unnest($1::text[], $2::text[], $3::bigint[]) AS u(tenant_id, record_id, row_rev)
		WHERE s.tenant_id = u.tenant_id AND s.record_id = u.record_id AND s.row_rev = u.row_rev`,
		tenants, records, revs); err != nil {
		return 0, fmt.Errorf("clear dirty: %w", err)
	}

	if m := p.Metrics; m != nil {
		m.ProjectorRows.Add(float64(len(got)))
		m.ProjectorBatch.Observe(float64(len(got)))
		for _, r := range got {
			m.ProjectorLag.Observe(now.Sub(r.updatedAt).Seconds())
			// Freshness = event receipt → queryable, for states produced by ingest (not by a
			// later classification of an older ingest).
			if r.classifiedAt == nil || r.classifiedAt.Before(r.ingestedAt) {
				m.Freshness.Observe(now.Sub(r.ingestedAt).Seconds())
			}
		}
	}
	return len(got), nil
}

// Run projects continuously while it holds the projector leader lock.
func (p *Projector) Run(ctx context.Context) {
	interval := p.Interval
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	for ctx.Err() == nil {
		lctx, release, ok, err := store.TryLeader(ctx, p.Pool, store.LockProjector)
		if err != nil || !ok {
			wait(ctx, 2*time.Second)
			continue
		}
		p.lead(lctx, interval)
		release()
	}
}

func (p *Projector) lead(ctx context.Context, interval time.Duration) {
	backoff := time.Second
	lastBacklog := time.Time{}
	for ctx.Err() == nil {
		n, err := p.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if p.Metrics != nil {
				p.Metrics.ProjectorFailures.Inc()
			}
			p.Log.Error("projection failed; will retry", "err", err, "backoff", backoff)
			wait(ctx, backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		if p.Metrics != nil && time.Since(lastBacklog) > 5*time.Second {
			var backlog int64
			if p.Pool.QueryRow(ctx, `SELECT count(*) FROM record_sync WHERE dirty`).Scan(&backlog) == nil {
				p.Metrics.ProjectorBacklog.Set(float64(backlog))
			}
			lastBacklog = time.Now()
		}
		if n == 0 {
			wait(ctx, interval)
		}
	}
}

// Rebuild marks every record (optionally one tenant's) dirty so the projector re-emits it.
// Re-emitted rows carry their current row_rev, so ClickHouse converges without a truncate.
func Rebuild(ctx context.Context, pool *pgxpool.Pool, tenant string) (int64, error) {
	tag, err := pool.Exec(ctx, `UPDATE record_sync SET dirty = true, dirty_since = now()
		WHERE ($1 = '' OR tenant_id = $1) AND NOT dirty`, tenant)
	return tag.RowsAffected(), err
}

func wait(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
