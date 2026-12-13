package classify_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/classify"
	"tributary/internal/model"
	"tributary/internal/pipeline"
	"tributary/internal/tenant"
	"tributary/internal/testutil"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

var cats = []tenant.Category{
	{Name: "billing", Description: "invoices, charges, refunds, payment, card declined, pricing"},
	{Name: "bug", Description: "errors, crashes, broken features, something not working"},
	{Name: "feature_request", Description: "asks for new functionality, integrations, wish, would be great"},
}

func setup(t *testing.T, pool *pgxpool.Pool, tenants ...string) {
	t.Helper()
	ctx := context.Background()
	for _, tn := range tenants {
		if _, err := tenant.Create(ctx, pool, tenant.CreateParams{ID: tn, Name: tn, APIKey: "k-" + tn}); err != nil {
			t.Fatal(err)
		}
		if _, err := tenant.SetTaxonomy(ctx, pool, tn, cats); err != nil {
			t.Fatal(err)
		}
	}
}

func put(t *testing.T, pool *pgxpool.Pool, tn, id, text string, v int64) {
	t.Helper()
	a := &pipeline.Applier{}
	err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		_, err := a.Apply(context.Background(), tx, &model.FeedbackEvent{
			TenantID: tn, Source: model.SourceGeneric, ExternalID: id, DeliveryID: id, Version: model.Version{TS: v},
			Text: text, CreatedAt: time.Now(), ReceivedAt: time.Now(),
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func states(t *testing.T, pool *pgxpool.Pool) map[string]int {
	rows, _ := pool.Query(context.Background(), `SELECT classify_state, count(*) FROM record_sync GROUP BY 1`)
	defer rows.Close()
	m := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		rows.Scan(&s, &n)
		m[s] = n
	}
	return m
}

func runUntil(t *testing.T, s *classify.Scheduler, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatal("condition not reached")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

func TestSchedulerClassifiesAndCaches(t *testing.T) {
	pool := testutil.PG(t)
	setup(t, pool, "acme", "globex")
	calls := &countingProvider{Provider: &classify.Baseline{}}
	s := &classify.Scheduler{Pool: pool, Provider: calls, Log: quiet, Workers: 2, BatchSize: 5, Poll: 10 * time.Millisecond}
	// Phase 1: 10 distinct texts per tenant, each sent twice → coalesced within batches.
	for i := 0; i < 20; i++ {
		put(t, pool, "acme", fmt.Sprint("a", i), fmt.Sprintf("my card was declined at checkout #%d", i%10), 1)
		put(t, pool, "globex", fmt.Sprint("g", i), fmt.Sprintf("the app crashes when exporting #%d", i%10), 1)
	}
	runUntil(t, s, func() bool { return states(t, pool)["done"] == 40 })
	phase1 := calls.items.Load()
	if phase1 >= 40 {
		t.Fatalf("no coalescing of identical content: %d provider items for 40 records", phase1)
	}
	// Phase 2: the same texts again → answered from the cache, zero provider items.
	for i := 20; i < 30; i++ {
		put(t, pool, "acme", fmt.Sprint("a", i), fmt.Sprintf("my card was declined at checkout #%d", i%10), 1)
		put(t, pool, "globex", fmt.Sprint("g", i), fmt.Sprintf("the app crashes when exporting #%d", i%10), 1)
	}
	runUntil(t, s, func() bool { return states(t, pool)["done"] == 60 })
	if calls.items.Load() != phase1 {
		t.Fatalf("cache missed: provider items went %d → %d", phase1, calls.items.Load())
	}
	var bad int
	pool.QueryRow(context.Background(), `SELECT count(*) FROM records WHERE class_content_hash <> content_hash OR category = ''`).Scan(&bad)
	if bad != 0 {
		t.Fatalf("%d records with missing/stale classification", bad)
	}
	var cat string
	pool.QueryRow(context.Background(), `SELECT category FROM records WHERE tenant_id = 'acme' LIMIT 1`).Scan(&cat)
	if cat != "billing" {
		t.Fatalf("baseline put a card-declined message in %q", cat)
	}
	var hits int
	pool.QueryRow(context.Background(), `SELECT count(*) FROM classifications WHERE cache_hit`).Scan(&hits)
	if hits < 40 { // 20 coalesced in phase 1 + 20 cache hits in phase 2
		t.Fatalf("reused classifications = %d, want ≥ 40", hits)
	}
}

// A result computed for old content must not be attached to new content (I7).
func TestStaleResultDiscarded(t *testing.T) {
	pool := testutil.PG(t)
	setup(t, pool, "acme")
	put(t, pool, "acme", "x", "refund please, double charged", 1)
	gate := make(chan struct{})
	slow := &gatedProvider{Provider: &classify.Baseline{}, gate: gate}
	s := &classify.Scheduler{Pool: pool, Provider: slow, Log: quiet, Workers: 1, BatchSize: 1, Poll: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	slow.waitEntered()
	put(t, pool, "acme", "x", "the editor crashes on save", 2) // content changes mid-flight
	close(gate)
	deadline := time.Now().Add(10 * time.Second)
	for states(t, pool)["done"] != 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	var cat, ch, h string
	pool.QueryRow(context.Background(), `SELECT category, class_content_hash, content_hash FROM records`).Scan(&cat, &ch, &h)
	if ch != h || cat != "bug" {
		t.Fatalf("got category %q for the new content (hash match %v)", cat, ch == h)
	}
}

func TestBudgetSkipsAndResumes(t *testing.T) {
	pool := testutil.PG(t)
	setup(t, pool, "acme")
	for i := 0; i < 10; i++ {
		put(t, pool, "acme", fmt.Sprint(i), fmt.Sprint("unique text number ", i), 1)
	}
	ctx := context.Background()
	if err := tenant.SetBudget(ctx, pool, "acme", 0.0000001); err != nil {
		t.Fatal(err)
	}
	sim := &classify.Sim{Concurrency: 4, MedianLatency: time.Millisecond, TimeScale: 1}
	s := &classify.Scheduler{Pool: pool, Provider: sim, Log: quiet, Workers: 2, BatchSize: 5, Poll: 10 * time.Millisecond}
	runUntil(t, s, func() bool { return states(t, pool)["skipped_budget"] == 10 })

	if err := tenant.SetBudget(ctx, pool, "acme", 100); err != nil {
		t.Fatal(err)
	}
	runUntil(t, s, func() bool { return states(t, pool)["done"] == 10 })
	var spent, reserved float64
	pool.QueryRow(ctx, `SELECT spent_usd, reserved_usd FROM tenant_budget`).Scan(&spent, &reserved)
	if spent <= 0 || reserved != 0 {
		t.Fatalf("spent=%v reserved=%v", spent, reserved)
	}
}

type countingProvider struct {
	classify.Provider
	items atomic.Int64
}

func (c *countingProvider) Classify(ctx context.Context, tax tenant.Taxonomy, items []classify.Item) (classify.Response, error) {
	c.items.Add(int64(len(items)))
	return c.Provider.Classify(ctx, tax, items)
}

type gatedProvider struct {
	classify.Provider
	gate    chan struct{}
	once    sync.Once
	entered chan struct{}
	mu      sync.Mutex
}

func (g *gatedProvider) init() {
	g.mu.Lock()
	if g.entered == nil {
		g.entered = make(chan struct{})
	}
	g.mu.Unlock()
}

func (g *gatedProvider) waitEntered() { g.init(); <-g.entered }

func (g *gatedProvider) Classify(ctx context.Context, tax tenant.Taxonomy, items []classify.Item) (classify.Response, error) {
	g.init()
	g.once.Do(func() { close(g.entered) })
	<-g.gate
	return g.Provider.Classify(ctx, tax, items)
}

// skippingProvider answers every item except those whose text contains "skip-me".
type skippingProvider struct {
	classify.Provider
	calls atomic.Int64
}

func (p *skippingProvider) Classify(ctx context.Context, tax tenant.Taxonomy, items []classify.Item) (classify.Response, error) {
	p.calls.Add(1)
	resp, err := p.Provider.Classify(ctx, tax, items)
	kept := resp.Results[:0]
	text := map[string]string{}
	for _, it := range items {
		text[it.RecordID] = it.Text
	}
	for _, r := range resp.Results {
		if !strings.Contains(text[r.RecordID], "skip-me") {
			kept = append(kept, r)
		}
	}
	resp.Results = kept
	return resp, err
}

// An item the model never answers must end in 'failed' after MaxAttempts instead of being
// re-sent (and billed) forever.
func TestUnansweredItemFailsAfterMaxAttempts(t *testing.T) {
	pool := testutil.PG(t)
	setup(t, pool, "acme")
	put(t, pool, "acme", "ok", "my card was declined", 1)
	put(t, pool, "acme", "bad", "skip-me please", 1)
	p := &skippingProvider{Provider: &classify.Baseline{}}
	s := &classify.Scheduler{Pool: pool, Provider: p, Log: quiet, Workers: 1, BatchSize: 5, Poll: 5 * time.Millisecond, MaxAttempts: 3}
	runUntil(t, s, func() bool { st := states(t, pool); return st["done"] == 1 && st["failed"] == 1 })
	if n := p.calls.Load(); n > 3 {
		t.Fatalf("unanswered item caused %d provider calls, want ≤ MaxAttempts (3)", n)
	}
}
