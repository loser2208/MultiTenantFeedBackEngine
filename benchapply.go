package loadgen

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/config"
	"tributary/internal/ingest"
	"tributary/internal/model"
	"tributary/internal/pipeline"
	"tributary/internal/queue"
	"tributary/internal/store"
	"tributary/internal/synth"
	"tributary/internal/tenant"
)

// ApplyPoint is apply throughput at one worker count.
type ApplyPoint struct {
	Workers   int     `json:"workers"`
	Messages  int     `json:"messages"`
	Objects   int     `json:"objects"`
	Seconds   float64 `json:"seconds"`
	MsgPerSec float64 `json:"messages_per_s"`
}

// ApplyReport is the bench-apply output.
type ApplyReport struct {
	Hardware string       `json:"hardware"`
	Points   []ApplyPoint `json:"points"`
	Note     string       `json:"note"`
}

// BenchApply pre-loads msgs messages over objects records (several versions per record, in
// shuffled order so the version guard and stale path are exercised), then times how long
// `workers` apply workers take to drain the queue. Each message is a full apply: version
// guard, record upsert, sync-state update, ack — all in the AckTx transaction.
func BenchApply(ctx context.Context, pool *pgxpool.Pool, workers, msgs, objects int, seed uint64) (ApplyPoint, error) {
	if err := store.ResetForTests(ctx, pool); err != nil {
		return ApplyPoint{}, err
	}
	if _, err := tenant.Create(ctx, pool, tenant.CreateParams{ID: "bench", Name: "bench", APIKey: "k-bench"}); err != nil {
		return ApplyPoint{}, err
	}
	gen := synth.New(seed, true)
	r := rand.New(rand.NewPCG(seed, 5))
	evs := make([]*model.FeedbackEvent, msgs)
	now := time.Now()
	want := map[string]int64{} // external id → highest version sent
	for i := range evs {
		obj := r.IntN(objects)
		it := gen.Next()
		evs[i] = &model.FeedbackEvent{
			TenantID: "bench", Source: model.SourceGeneric, ExternalID: fmt.Sprintf("o%06d", obj),
			DeliveryID: fmt.Sprintf("d%07d", i), Version: model.Version{TS: int64(r.IntN(1_000_000) + 1)},
			Text: it.Text, CreatedAt: now, ReceivedAt: now,
			Attrs: map[string]model.AttrValue{"plan": model.StringAttr([]string{"free", "pro", "enterprise"}[obj%3])},
		}
		want[evs[i].ExternalID] = max(want[evs[i].ExternalID], evs[i].Version.TS)
	}
	ing := &ingest.Ingestor{Pool: pool}
	for start := 0; start < len(evs); start += 1000 {
		end := min(start+1000, len(evs))
		if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, _, err := ing.Batch(ctx, tx, evs[start:end])
			return err
		}); err != nil {
			return ApplyPoint{}, err
		}
	}
	q := queue.New(pool, queue.Realtime, 30*time.Second, 5)
	w := &pipeline.Worker{Pool: pool, Queue: q, Applier: &pipeline.Applier{},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	t0 := time.Now()
	go func() { w.RunPool(wctx, workers); close(done) }()
	for {
		st, err := q.Stats(ctx)
		if err != nil {
			cancel()
			return ApplyPoint{}, err
		}
		if st.Pending == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	el := time.Since(t0).Seconds()
	cancel()
	<-done
	var dead int
	pool.QueryRow(ctx, `SELECT count(*) FROM dead_letters`).Scan(&dead)
	if dead > 0 {
		return ApplyPoint{}, fmt.Errorf("%d messages dead-lettered during benchmark", dead)
	}
	// A throughput number is worthless if work was lost: every record must have converged
	// to the highest version sent for it, whatever order the messages were applied in.
	rows, err := pool.Query(ctx, `SELECT external_id, v_ts FROM records WHERE tenant_id = 'bench'`)
	if err != nil {
		return ApplyPoint{}, err
	}
	got := 0
	for rows.Next() {
		var ext string
		var v int64
		if err := rows.Scan(&ext, &v); err != nil {
			rows.Close()
			return ApplyPoint{}, err
		}
		if want[ext] != v {
			rows.Close()
			return ApplyPoint{}, fmt.Errorf("record %s converged to version %d, want %d", ext, v, want[ext])
		}
		got++
	}
	rows.Close()
	if got != len(want) {
		return ApplyPoint{}, fmt.Errorf("%d records, want %d", got, len(want))
	}
	return ApplyPoint{Workers: workers, Messages: msgs, Objects: objects, Seconds: el, MsgPerSec: float64(msgs) / el}, nil
}

// BenchApplyCmd implements `tributary bench-apply`.
func BenchApplyCmd(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("bench-apply", flag.ExitOnError)
	ws := fs.String("workers", "1,2,4,8,16", "worker counts")
	msgs := fs.Int("messages", 20000, "messages per point")
	objects := fs.Int("objects", 5000, "distinct records (messages per record ≈ messages/objects)")
	db := fs.String("db", "tributary_bench", "dedicated database (TRUNCATED)")
	out := fs.String("out", "results/bench_apply.json", "JSON output")
	fs.Parse(args)
	pool, err := benchPool(ctx, cfg.PostgresDSN, *db, 64)
	if err != nil {
		return err
	}
	defer pool.Close()
	rep := &ApplyReport{Hardware: hardware(),
		Note: "Each message: inbox-deduplicated delivery → group lease → version-guarded full-snapshot apply → AckTx commit. Single local Postgres, default config, fsync on."}
	fmt.Printf("| workers | messages | records | seconds | msgs/s |\n|---|---|---|---|---|\n")
	for _, s := range splitCSV(*ws) {
		n, err := strconv.Atoi(s)
		if err != nil {
			return fmt.Errorf("bad worker count %q", s)
		}
		p, err := BenchApply(ctx, pool, n, *msgs, *objects, 7)
		if err != nil {
			return err
		}
		fmt.Printf("| %d | %d | %d | %.2f | %.0f |\n", p.Workers, p.Messages, p.Objects, p.Seconds, p.MsgPerSec)
		rep.Points = append(rep.Points, p)
	}
	return writeJSON(*out, rep)
}

func splitComma(s string) []string {
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}
