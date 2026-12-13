// Package e2e holds whole-pipeline tests against real Postgres and ClickHouse.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/ingest"
	"tributary/internal/model"
	"tributary/internal/pipeline"
	"tributary/internal/project"
	"tributary/internal/queue"
	"tributary/internal/testutil"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// history generates a random, strictly versioned sequence of full-snapshot events for one
// object: creates, edits (some to identical text → no-op), attribute changes, deletes and
// re-creates.
func history(r *rand.Rand, tenant string, obj int) []*model.FeedbackEvent {
	n := 1 + r.IntN(6)
	var out []*model.FeedbackEvent
	v := int64(1 + r.IntN(5))
	text := fmt.Sprintf("feedback %d/%d", obj, 0)
	attrs := map[string]model.AttrValue{}
	created := time.Date(2026, 1, 1+r.IntN(60), 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		deleted := false
		switch op := r.IntN(10); {
		case op < 4 && i > 0:
			text = fmt.Sprintf("feedback %d/%d", obj, i) // edit
		case op < 6 && i > 0:
			attrs = map[string]model.AttrValue{"plan": model.StringAttr([]string{"free", "pro", "ent"}[r.IntN(3)])}
			if r.IntN(2) == 0 {
				attrs["seats"] = model.NumberAttr(float64(r.IntN(500)))
			}
		case op < 7 && i > 0:
			// same state again at a newer version (no-op)
		case op < 9 && i > 0:
			deleted = true
		}
		cp := map[string]model.AttrValue{}
		for k, a := range attrs {
			cp[k] = a
		}
		out = append(out, &model.FeedbackEvent{
			TenantID: tenant, Source: model.SourceGeneric, ExternalID: fmt.Sprintf("obj-%d", obj),
			DeliveryID: fmt.Sprintf("obj-%d@%d", obj, v), Version: model.Version{TS: v},
			Text: text, Deleted: deleted, Author: "u", CreatedAt: created, Attrs: cp,
			ReceivedAt: time.Now().UTC(),
		})
		v += int64(1 + r.IntN(3))
	}
	return out
}

func seed(t *testing.T) uint64 {
	if s := os.Getenv("TRIBUTARY_SEED"); s != "" {
		v, _ := strconv.ParseUint(s, 10, 64)
		return v
	}
	return uint64(time.Now().UnixNano())
}

// TestConvergence is the core property: for random histories, delivered with duplicates,
// re-keyed redeliveries and global reordering, through concurrent producers, concurrent
// consumers and consumers that crash mid-lease — Postgres ends at the max-version state of
// every object, nothing is resurrected, and ClickHouse (FINAL) equals Postgres.
func TestConvergence(t *testing.T) {
	pool := testutil.PG(t)
	ch := testutil.CH(t)
	s := seed(t)
	t.Logf("seed=%d (rerun with TRIBUTARY_SEED=%d)", s, s)
	r := rand.New(rand.NewPCG(s, s^0x9e3779b97f4a7c15))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// ---- generate
	want := map[string]*model.FeedbackEvent{} // record id → max-version event
	var deliveries []*model.FeedbackEvent
	for _, tenant := range []string{"t1", "t2", "t3"} {
		for obj := 0; obj < 80; obj++ {
			h := history(r, tenant, obj)
			want[h[len(h)-1].RecordID()] = h[len(h)-1]
			for _, e := range h {
				for d := 0; d < 1+r.IntN(3); d++ { // exact duplicates → inbox dedup
					deliveries = append(deliveries, e)
				}
				if r.IntN(5) == 0 { // same event under a new delivery key → stale/noop at apply
					c := *e
					c.DeliveryID += "-redelivered"
					deliveries = append(deliveries, &c)
				}
			}
		}
	}
	r.Shuffle(len(deliveries), func(i, j int) { deliveries[i], deliveries[j] = deliveries[j], deliveries[i] })
	t.Logf("%d objects, %d deliveries", len(want), len(deliveries))

	// ---- ingest concurrently while consumers run
	q := queue.New(pool, queue.Realtime, 400*time.Millisecond, 50)
	w := &pipeline.Worker{Pool: pool, Queue: q, Applier: &pipeline.Applier{Registry: pipeline.NewRegistry(time.Minute)},
		Log: quiet, MaxGroups: 3, PerGroup: 5}
	wctx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.Run(wctx) }()
	}
	// A crashing consumer: leases groups and walks away, forcing redelivery after expiry.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for wctx.Err() == nil {
			q.Receive(wctx, 1, 5)
			time.Sleep(15 * time.Millisecond)
		}
	}()

	ing := &ingest.Ingestor{Pool: pool}
	var iwg sync.WaitGroup
	work := make(chan *model.FeedbackEvent)
	for i := 0; i < 8; i++ {
		iwg.Add(1)
		go func() {
			defer iwg.Done()
			for e := range work {
				if _, err := ing.One(ctx, e, ""); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	for _, d := range deliveries {
		work <- d
	}
	close(work)
	iwg.Wait()

	waitFor(t, ctx, "queue to drain", func() bool {
		var n int
		pool.QueryRow(ctx, `SELECT count(*) FROM queue_groups`).Scan(&n)
		return n == 0
	})
	stopWorkers()
	wg.Wait()

	var dead int
	pool.QueryRow(ctx, `SELECT count(*) FROM dead_letters`).Scan(&dead)
	if dead != 0 {
		t.Fatalf("%d dead letters", dead)
	}

	// ---- Postgres == max-version model
	assertPG(t, ctx, pool, want)

	// ---- project, with one simulated crash between the CH insert and the dirty-clear
	crashed := false
	p := &project.Projector{Pool: pool, CH: ch, Log: quiet, Batch: 97, BeforeClear: func() error {
		if !crashed {
			crashed = true
			return errors.New("simulated crash after clickhouse insert")
		}
		return nil
	}}
	if _, err := p.RunOnce(ctx); err == nil {
		t.Fatal("expected simulated crash")
	}
	for {
		n, err := p.RunOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	rep, err := project.Reconcile(ctx, pool, ch, "")
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() || rep.InFlight != 0 || rep.BucketsMismatch != 0 {
		t.Fatalf("reconcile: %+v", rep)
	}
	assertCH(t, ctx, ch, want)
}

func assertPG(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want map[string]*model.FeedbackEvent) {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT record_id, v_ts, deleted, text, attrs_s, attrs_n FROM records`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var id, text string
		var vts int64
		var deleted bool
		var as map[string]string
		var an map[string]float64
		if err := rows.Scan(&id, &vts, &deleted, &text, &as, &an); err != nil {
			t.Fatal(err)
		}
		seen++
		w, ok := want[id]
		if !ok {
			t.Fatalf("unexpected record %s", id)
		}
		if vts != w.Version.TS || deleted != w.Deleted {
			t.Fatalf("%s: got v=%d deleted=%v, want v=%d deleted=%v", id, vts, deleted, w.Version.TS, w.Deleted)
		}
		if !deleted {
			if text != w.Text || len(as)+len(an) != len(w.Attrs) {
				t.Fatalf("%s: got text=%q attrs=%v %v, want %q %v", id, text, as, an, w.Text, w.Attrs)
			}
		}
	}
	if seen != len(want) {
		t.Fatalf("records: got %d want %d", seen, len(want))
	}
}

func assertCH(t *testing.T, ctx context.Context, ch driver.Conn, want map[string]*model.FeedbackEvent) {
	t.Helper()
	rows, err := ch.Query(ctx, `SELECT record_id, text FROM feedback FINAL WHERE is_deleted = 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	live := 0
	for rows.Next() {
		var id, text string
		if err := rows.Scan(&id, &text); err != nil {
			t.Fatal(err)
		}
		w := want[id]
		if w == nil || w.Deleted || w.Text != text {
			t.Fatalf("clickhouse row %s=%q disagrees with model %+v", id, text, w)
		}
		live++
	}
	expect := 0
	for _, w := range want {
		if !w.Deleted {
			expect++
		}
	}
	if live != expect {
		t.Fatalf("clickhouse live rows %d, want %d", live, expect)
	}
}

func waitFor(t *testing.T, ctx context.Context, what string, cond func() bool) {
	t.Helper()
	for !cond() {
		if ctx.Err() != nil {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
