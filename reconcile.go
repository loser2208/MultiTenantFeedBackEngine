package project

import (
	"context"
	"fmt"
	"sort"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Report is the outcome of comparing Postgres (truth) with ClickHouse (view).
type Report struct {
	Tenants         int
	LiveRecordsPG   int64
	LiveRecordsCH   int64
	BucketsChecked  int
	BucketsMismatch int
	InFlight        int64       // dirty in PG: lag, not divergence
	Divergent       []Divergent // settled in PG but different in CH
	QueueCounterBad int64       // groups whose pending counter != message count
}

type Divergent struct {
	Tenant, Record string
	PGRev, CHRev   int64 // CHRev = 0: missing
	Reason         string
}

func (r *Report) OK() bool { return len(r.Divergent) == 0 && r.QueueCounterBad == 0 }

type bucketKey struct{ tenant, bucket string }
type bucketStat struct{ n, sum int64 }

// Reconcile compares per-(tenant, 2-hex-char bucket) count + sum(row_rev) of live records,
// computed identically on both sides, and drills into mismatching buckets record by record.
// Records still dirty in Postgres are reported as in-flight, not as divergence.
func Reconcile(ctx context.Context, pool *pgxpool.Pool, ch driver.Conn, tenant string) (*Report, error) {
	rep := &Report{}
	pg := map[bucketKey]bucketStat{}
	rows, err := pool.Query(ctx, `
		SELECT r.tenant_id, substr(r.record_id, 1, 2), count(*), coalesce(sum(s.row_rev), 0)
		FROM records r JOIN record_sync s USING (tenant_id, record_id)
		WHERE NOT r.deleted AND ($1 = '' OR r.tenant_id = $1)
		GROUP BY 1, 2`, tenant)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var k bucketKey
		var s bucketStat
		if err := rows.Scan(&k.tenant, &k.bucket, &s.n, &s.sum); err != nil {
			rows.Close()
			return nil, err
		}
		pg[k] = s
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reconcile scan: %w", err)
	}

	chStats := map[bucketKey]bucketStat{}
	crows, err := ch.Query(ctx, `
		SELECT tenant_id, substring(record_id, 1, 2), count(), sum(row_rev)
		FROM feedback FINAL
		WHERE is_deleted = 0 AND ({tenant:String} = '' OR tenant_id = {tenant:String})
		GROUP BY 1, 2`, driver.NamedValue{Name: "tenant", Value: tenant})
	if err != nil {
		return nil, err
	}
	for crows.Next() {
		var k bucketKey
		var n, sum uint64
		if err := crows.Scan(&k.tenant, &k.bucket, &n, &sum); err != nil {
			crows.Close()
			return nil, err
		}
		chStats[k] = bucketStat{int64(n), int64(sum)}
	}
	crows.Close()
	if err := crows.Err(); err != nil {
		return nil, fmt.Errorf("reconcile scan: %w", err)
	}

	keys := map[bucketKey]bool{}
	tenants := map[string]bool{}
	for k, s := range pg {
		keys[k] = true
		tenants[k.tenant] = true
		rep.LiveRecordsPG += s.n
	}
	for k, s := range chStats {
		keys[k] = true
		tenants[k.tenant] = true
		rep.LiveRecordsCH += s.n
	}
	rep.Tenants = len(tenants)
	rep.BucketsChecked = len(keys)
	var bad []bucketKey
	for k := range keys {
		if pg[k] != chStats[k] {
			bad = append(bad, k)
		}
	}
	sort.Slice(bad, func(i, j int) bool { return bad[i].tenant+bad[i].bucket < bad[j].tenant+bad[j].bucket })
	rep.BucketsMismatch = len(bad)
	for _, k := range bad {
		if err := drillDown(ctx, pool, ch, k, rep); err != nil {
			return nil, err
		}
	}
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM queue_groups g
		WHERE g.pending <> (SELECT count(*) FROM queue_messages m WHERE m.queue = g.queue AND m.group_id = g.group_id)
		  AND ($1 = '' OR g.tenant_id = $1)`, tenant).Scan(&rep.QueueCounterBad); err != nil {
		return nil, err
	}
	return rep, nil
}

func drillDown(ctx context.Context, pool *pgxpool.Pool, ch driver.Conn, k bucketKey, rep *Report) error {
	type pgRec struct {
		rev            int64
		deleted, dirty bool
	}
	pgRecs := map[string]pgRec{}
	rows, err := pool.Query(ctx, `
		SELECT r.record_id, s.row_rev, r.deleted, s.dirty
		FROM records r JOIN record_sync s USING (tenant_id, record_id)
		WHERE r.tenant_id = $1 AND substr(r.record_id, 1, 2) = $2`, k.tenant, k.bucket)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id string
		var r pgRec
		if err := rows.Scan(&id, &r.rev, &r.deleted, &r.dirty); err != nil {
			rows.Close()
			return err
		}
		pgRecs[id] = r
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("reconcile scan: %w", err)
	}

	chRecs := map[string]int64{}
	crows, err := ch.Query(ctx, `
		SELECT record_id, row_rev FROM feedback FINAL
		WHERE tenant_id = {t:String} AND substring(record_id, 1, 2) = {b:String} AND is_deleted = 0`,
		driver.NamedValue{Name: "t", Value: k.tenant}, driver.NamedValue{Name: "b", Value: k.bucket})
	if err != nil {
		return err
	}
	for crows.Next() {
		var id string
		var rev uint64
		if err := crows.Scan(&id, &rev); err != nil {
			crows.Close()
			return err
		}
		chRecs[id] = int64(rev)
	}
	crows.Close()
	if err := crows.Err(); err != nil {
		return fmt.Errorf("reconcile scan: %w", err)
	}

	for id, p := range pgRecs {
		chRev, inCH := chRecs[id]
		switch {
		case p.dirty:
			if p.deleted == inCH || (inCH && chRev != p.rev) {
				rep.InFlight++
			}
		case p.deleted && inCH:
			rep.Divergent = append(rep.Divergent, Divergent{k.tenant, id, p.rev, chRev, "deleted in PG, live in CH"})
		case !p.deleted && !inCH:
			rep.Divergent = append(rep.Divergent, Divergent{k.tenant, id, p.rev, 0, "missing in CH"})
		case !p.deleted && chRev != p.rev:
			rep.Divergent = append(rep.Divergent, Divergent{k.tenant, id, p.rev, chRev, fmt.Sprintf("row_rev %d in CH", chRev)})
		}
	}
	for id, rev := range chRecs {
		if _, ok := pgRecs[id]; !ok {
			rep.Divergent = append(rep.Divergent, Divergent{k.tenant, id, 0, rev, "in CH but not in PG"})
		}
	}
	return nil
}
