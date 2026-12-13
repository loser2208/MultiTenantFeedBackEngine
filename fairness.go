package loadgen

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/classify"
	"tributary/internal/config"
	"tributary/internal/model"
	"tributary/internal/pipeline"
	"tributary/internal/store"
	"tributary/internal/synth"
	"tributary/internal/tenant"
)

// FairnessParams configures one noisy-neighbour run.
type FairnessParams struct {
	Mode        string        // drr | fifo
	Seconds     float64       // arrival window
	Warmup      float64       // seconds excluded from measurement at the start
	Light       int           // number of light tenants (B..)
	LightRate   float64       // arrivals/s per light tenant
	HeavyFactor float64       // heavy tenant rate = HeavyFactor × LightRate
	Workers     int           // concurrent provider calls
	BatchSize   int           // items per call
	Latency     time.Duration // simulated median call latency, fixed part (real time)
	PerItem     time.Duration // simulated latency per item in the call (output tokens)
	Inserters   int           // parallel ingest goroutines in the load generator
	Seed        uint64
}

// FairnessRun is the measured outcome of one run.
type FairnessRun struct {
	Mode string `json:"mode"`
	Seed uint64 `json:"seed"`
	// Light tenants (B..), pooled: time from becoming pending to being dispatched to the
	// provider (scheduler wait), and from ingestion to classified (end to end).
	LightN          int     `json:"light_samples"`
	LightCensored   int     `json:"light_censored"` // measured items still unfinished at drain timeout
	LightWaitP50    float64 `json:"light_wait_p50_s"`
	LightWaitP99    float64 `json:"light_wait_p99_s"`
	LightE2EP50     float64 `json:"light_e2e_p50_s"`
	LightE2EP99     float64 `json:"light_e2e_p99_s"`
	HeavyE2EP50     float64 `json:"heavy_e2e_p50_s"`
	HeavyThroughput float64 `json:"heavy_items_per_s"` // completions during the measurement window
	TotalThroughput float64 `json:"total_items_per_s"`
	OfferedPerSec   float64 `json:"offered_items_per_s"` // as actually generated
	MeanBatch       float64 `json:"mean_batch_items"`    // items per provider call
	ServiceP50      float64 `json:"service_p50_s"`       // dispatch → done (provider call + result write)
	HeavyCensoredOK int     `json:"heavy_samples"`       // heavy items measured and finished before drain ended
}

// RunFairness executes one run against a dedicated database (it truncates everything).
func RunFairness(ctx context.Context, pool *pgxpool.Pool, p FairnessParams, log *slog.Logger) (*FairnessRun, error) {
	if err := store.ResetForTests(ctx, pool); err != nil {
		return nil, err
	}
	tenants := []string{"heavy"}
	for i := 0; i < p.Light; i++ {
		tenants = append(tenants, fmt.Sprintf("light%02d", i+1))
	}
	for _, tn := range tenants {
		if _, err := tenant.Create(ctx, pool, tenant.CreateParams{ID: tn, Name: tn, APIKey: "k-" + tn}); err != nil {
			return nil, err
		}
		if _, err := tenant.SetTaxonomy(ctx, pool, tn, synth.Taxonomy); err != nil {
			return nil, err
		}
	}

	sim := &classify.Sim{Concurrency: p.Workers, MedianLatency: p.Latency, PerItem: p.PerItem, Sigma: 0.5, TimeScale: 1}
	type obsRec struct {
		heavy                   bool
		ingested, pending, disp time.Time
		done                    time.Time
	}
	var mu sync.Mutex
	var obs []obsRec
	sched := &classify.Scheduler{
		Pool: pool, Provider: sim, Log: log, Mode: p.Mode,
		Workers: p.Workers, BatchSize: p.BatchSize, Poll: 20 * time.Millisecond,
		Observe: func(o classify.Observation) {
			mu.Lock()
			obs = append(obs, obsRec{o.Tenant == "heavy", o.IngestedAt, o.PendingSince, o.Dispatched, o.DoneAt})
			mu.Unlock()
		},
	}
	sctx, stop := context.WithCancel(ctx)
	defer stop()
	var swg sync.WaitGroup
	swg.Add(1)
	go func() { defer swg.Done(); sched.Run(sctx) }()

	// Open-loop Poisson arrivals: the schedule is fixed up front, independent of how fast
	// the system drains (closed-loop generators hide queueing delay).
	type arrival struct {
		at     time.Duration
		tenant string
		text   string
	}
	r := rand.New(rand.NewPCG(p.Seed, 99))
	var arrivals []arrival
	rates := map[string]float64{"heavy": p.LightRate * p.HeavyFactor}
	for _, tn := range tenants[1:] {
		rates[tn] = p.LightRate
	}
	window := time.Duration(p.Seconds * float64(time.Second))
	for _, tn := range tenants {
		t := 0.0
		for {
			t += r.ExpFloat64() / rates[tn]
			at := time.Duration(t * float64(time.Second))
			if at >= window {
				break
			}
			arrivals = append(arrivals, arrival{at: at, tenant: tn})
		}
	}
	sort.Slice(arrivals, func(i, j int) bool { return arrivals[i].at < arrivals[j].at })

	gen := synth.New(p.Seed, true) // unique texts: no cache hits, every item costs capacity
	applier := &pipeline.Applier{}
	start := time.Now()
	measureFrom := start.Add(time.Duration(p.Warmup * float64(time.Second)))
	measureTo := start.Add(window)
	lightMeasured := 0
	// Arrivals are cut into 5ms slices; each slice commits in one transaction on one of
	// several inserter goroutines, so a slow commit never delays the schedule. Arrival
	// timestamps are exact (ReceivedAt = scheduled time); only commits are grouped.
	for _, a := range arrivals {
		if a.tenant != "heavy" && a.at >= time.Duration(p.Warmup*float64(time.Second)) {
			lightMeasured++
		}
	}
	slices := make(chan []arrival, 1024)
	var insErr error
	var insMu sync.Mutex
	var iwg sync.WaitGroup
	var seq int64
	var seqMu sync.Mutex
	nextIDs := func(n int) int64 {
		seqMu.Lock()
		defer seqMu.Unlock()
		s0 := seq
		seq += int64(n)
		return s0
	}
	for i := range arrivals {
		arrivals[i].text = gen.Next().Text
	}
	for w := 0; w < max(1, p.Inserters); w++ {
		iwg.Add(1)
		go func() {
			defer iwg.Done()
			for batch := range slices {
				base := nextIDs(len(batch))
				err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					for k, a := range batch {
						at := start.Add(a.at)
						id := fmt.Sprintf("m%07d", base+int64(k))
						if _, err := applier.Apply(ctx, tx, &model.FeedbackEvent{
							TenantID: a.tenant, Source: model.SourceGeneric, ExternalID: id, DeliveryID: id,
							Version: model.Version{TS: 1}, Text: a.text, CreatedAt: at, ReceivedAt: at,
						}); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					insMu.Lock()
					insErr = err
					insMu.Unlock()
				}
			}
		}()
	}
	next := 0
	for next < len(arrivals) && ctx.Err() == nil {
		now := time.Since(start)
		end := next
		for end < len(arrivals) && arrivals[end].at <= now {
			end++
		}
		if end > next {
			slices <- arrivals[next:end]
			next = end
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(slices)
	iwg.Wait()
	if insErr != nil {
		return nil, insErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	offeredActual := float64(len(arrivals)) / time.Since(start).Seconds()
	lag := time.Since(start) - window
	if lag > 2*time.Second {
		log.Warn("load generator fell behind its schedule; offered load is lower than requested", "lag", lag)
	}

	// Drain: keep classifying until every measured light item is done (or time out and
	// report the remainder as censored rather than silently dropping the worst samples).
	drainDeadline := time.Now().Add(3*window + 30*time.Second)
	countLight := func() int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, o := range obs {
			if !o.heavy && !o.ingested.Before(measureFrom) && o.ingested.Before(measureTo) {
				n++
			}
		}
		return n
	}
	for countLight() < lightMeasured && time.Now().Before(drainDeadline) && ctx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	swg.Wait()

	run := &FairnessRun{Mode: p.Mode, Seed: p.Seed}
	var lw, le, he []float64
	var heavyDone, allDone int
	var svc []float64
	calls := map[string]bool{}
	mu.Lock()
	for _, o := range obs {
		svc = append(svc, o.done.Sub(o.disp).Seconds())
		calls[fmt.Sprint(o.heavy, o.disp.UnixNano())] = true
		if !o.done.Before(measureFrom) && o.done.Before(measureTo) {
			allDone++
			if o.heavy {
				heavyDone++
			}
		}
		if o.ingested.Before(measureFrom) || !o.ingested.Before(measureTo) {
			continue
		}
		if o.heavy {
			he = append(he, o.done.Sub(o.ingested).Seconds())
		} else {
			lw = append(lw, o.disp.Sub(o.pending).Seconds())
			le = append(le, o.done.Sub(o.ingested).Seconds())
		}
	}
	mu.Unlock()
	span := measureTo.Sub(measureFrom).Seconds()
	run.LightN = len(le)
	run.LightCensored = lightMeasured - len(le)
	run.LightWaitP50, run.LightWaitP99 = pct(lw, 0.5), pct(lw, 0.99)
	run.LightE2EP50, run.LightE2EP99 = pct(le, 0.5), pct(le, 0.99)
	run.HeavyE2EP50 = pct(he, 0.5)
	run.HeavyThroughput = float64(heavyDone) / span
	run.TotalThroughput = float64(allDone) / span
	run.OfferedPerSec = offeredActual
	run.ServiceP50 = pct(svc, 0.5)
	if len(calls) > 0 {
		run.MeanBatch = float64(len(obs)) / float64(len(calls))
	}
	run.HeavyCensoredOK = len(he)
	return run, nil
}

func pct(v []float64, q float64) float64 {
	if len(v) == 0 {
		return -1 // no samples (JSON has no NaN)
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	return s[int(math.Ceil(q*float64(len(s))))-1]
}

// FairnessReport aggregates runs per mode.
type FairnessReport struct {
	Params   FairnessParams `json:"params"`
	Capacity float64        `json:"modelled_capacity_items_per_s"`
	Hardware string         `json:"hardware"`
	Runs     []*FairnessRun `json:"runs"`
}

// FairnessCmd implements `tributary fairness`.
func FairnessCmd(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("fairness", flag.ExitOnError)
	runs := fs.Int("runs", 5, "runs per mode (different seeds)")
	secs := fs.Float64("seconds", 60, "arrival window per run")
	warm := fs.Float64("warmup", 10, "seconds excluded at the start of each run")
	light := fs.Int("light", 9, "number of light tenants")
	lightRate := fs.Float64("light-rate", 4, "arrivals/s per light tenant")
	heavy := fs.Float64("heavy-factor", 100, "heavy tenant rate as a multiple of a light tenant's")
	workers := fs.Int("workers", 8, "concurrent provider calls")
	batch := fs.Int("batch", 10, "items per provider call")
	latency := fs.Duration("latency", 150*time.Millisecond, "simulated median provider latency, fixed part")
	perItem := fs.Duration("per-item", 25*time.Millisecond, "simulated latency per item in a call")
	inserters := fs.Int("inserters", 4, "parallel load-generator inserters")
	modes := fs.String("modes", "fifo,drr", "modes to compare")
	db := fs.String("db", "tributary_bench", "dedicated database (TRUNCATED on every run)")
	out := fs.String("out", "results/fairness.json", "JSON output")
	seedBase := fs.Int("seed-base", 1000, "seed of run 1 (run i uses seed-base+i-1); lets a single run be repeated")
	fs.Parse(args)

	pool, err := benchPool(ctx, cfg.PostgresDSN, *db, 40)
	if err != nil {
		return err
	}
	defer pool.Close()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	base := FairnessParams{Seconds: *secs, Warmup: *warm, Light: *light, LightRate: *lightRate, HeavyFactor: *heavy,
		Workers: *workers, BatchSize: *batch, Latency: *latency, PerItem: *perItem, Inserters: *inserters}
	// Median-latency capacity; the lognormal mean is e^(σ²/2) ≈ 1.13× higher, so true capacity
	// is a little lower than this.
	capacity := float64(*workers**batch) / (*latency + time.Duration(*batch)**perItem).Seconds()
	offered := base.LightRate*base.HeavyFactor + float64(base.Light)*base.LightRate
	fmt.Fprintf(os.Stderr, "offered %.0f items/s vs modelled capacity ≈ %.0f items/s (%.2fx)\n", offered, capacity, offered/capacity)
	rep := &FairnessReport{Params: base, Capacity: capacity, Hardware: hardware()}
	for i := 0; i < *runs; i++ {
		for _, m := range splitCSV(*modes) {
			p := base
			p.Mode = m
			p.Seed = uint64(*seedBase + i)
			fmt.Fprintf(os.Stderr, "run %d/%d mode=%s…\n", i+1, *runs, m)
			r, err := RunFairness(ctx, pool, p, log)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "  light wait p50=%.3fs p99=%.3fs  light e2e p99=%.3fs  heavy %.0f/s total %.0f/s offered %.0f/s  batch %.1f  service p50 %.3fs  (n=%d, censored=%d)\n",
				r.LightWaitP50, r.LightWaitP99, r.LightE2EP99, r.HeavyThroughput, r.TotalThroughput, r.OfferedPerSec, r.MeanBatch, r.ServiceP50, r.LightN, r.LightCensored)
			rep.Runs = append(rep.Runs, r)
		}
	}
	printFairness(os.Stdout, rep)
	return writeJSON(*out, rep)
}

func printFairness(w io.Writer, rep *FairnessReport) {
	by := map[string][]*FairnessRun{}
	var order []string
	for _, r := range rep.Runs {
		if _, ok := by[r.Mode]; !ok {
			order = append(order, r.Mode)
		}
		by[r.Mode] = append(by[r.Mode], r)
	}
	fmt.Fprintf(w, "\n| mode | runs | light samples | light wait p50 | light wait p99 | light e2e p99 | heavy items/s | total items/s | censored |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, m := range order {
		rs := by[m]
		var n, cen int
		var w50, w99, e99, hv, tot []float64
		for _, r := range rs {
			n += r.LightN
			cen += r.LightCensored
			w50 = append(w50, r.LightWaitP50)
			w99 = append(w99, r.LightWaitP99)
			e99 = append(e99, r.LightE2EP99)
			hv = append(hv, r.HeavyThroughput)
			tot = append(tot, r.TotalThroughput)
		}
		fmt.Fprintf(w, "| %s | %d | %d | %s | %s | %s | %s | %s | %d |\n", m, len(rs), n,
			medRange(w50, "s"), medRange(w99, "s"), medRange(e99, "s"), medRange(hv, ""), medRange(tot, ""), cen)
	}
	fmt.Fprintln(w, "\ncells: median across runs [min–max]")
}

func medRange(v []float64, unit string) string {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	f := "%.3f"
	if unit == "" {
		f = "%.0f"
	}
	return fmt.Sprintf(f+"%s ["+f+"–"+f+"]", s[len(s)/2], unit, s[0], s[len(s)-1])
}

func writeJSON(path string, v any) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func hardware() string {
	return fmt.Sprintf("%s/%s, %d logical CPUs, %s; Postgres on localhost", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range splitComma(s) {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
