// Package app wires the components into runnable roles. Package boundaries are the service
// boundaries: each role below could be its own deployable (Lambda/ECS task) — locally they
// share one process.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"tributary/internal/classify"
	"tributary/internal/config"
	"tributary/internal/ingest"
	"tributary/internal/obs"
	"tributary/internal/pipeline"
	"tributary/internal/project"
	"tributary/internal/query"
	"tributary/internal/queue"
	"tributary/internal/store"
	"tributary/internal/tenant"
)

// Roles selects what a process runs.
type Roles struct {
	API, Apply, Project, Classify, Janitor bool
}

func AllRoles() Roles { return Roles{true, true, true, true, true} }

type App struct {
	Cfg     config.Config
	Log     *slog.Logger
	Metrics *obs.Metrics
	Pool    *pgxpool.Pool
	CH      driver.Conn // nil when ClickHouse is disabled

	shed atomic.Bool
}

// Open connects to the stores and runs migrations.
func Open(ctx context.Context, cfg config.Config, log *slog.Logger) (*App, error) {
	pool, err := store.Open(ctx, cfg.PostgresDSN, 64)
	if err != nil {
		return nil, err
	}
	if _, err := store.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	a := &App{Cfg: cfg, Log: log, Metrics: obs.NewMetrics(), Pool: pool}
	if cfg.ClickHouseDSN != "" {
		ch, err := project.OpenClickHouse(ctx, cfg.ClickHouseDSN)
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("clickhouse: %w (set TRIBUTARY_CH_DSN= to run without it)", err)
		}
		if err := project.MigrateClickHouse(ctx, ch); err != nil {
			pool.Close()
			return nil, err
		}
		a.CH = ch
	}
	return a, nil
}

func (a *App) Close() {
	if a.CH != nil {
		a.CH.Close()
	}
	a.Pool.Close()
}

// Provider builds the configured classifier provider.
func (a *App) Provider() (classify.Provider, error) {
	switch a.Cfg.ClassifierProvider {
	case "baseline":
		return &classify.Baseline{}, nil
	case "sim":
		return &classify.Sim{Concurrency: 16, MedianLatency: 800 * time.Millisecond, PerItem: 40 * time.Millisecond, TPM: 2_000_000, TimeScale: 1}, nil
	case "claude":
		return classify.NewClaude(a.Cfg.ClaudeModel, a.Cfg.ClaudeEffort), nil
	case "none", "":
		return nil, nil
	}
	return nil, fmt.Errorf("unknown classifier %q (claude | baseline | sim | none)", a.Cfg.ClassifierProvider)
}

// Run starts the selected roles and blocks until ctx is cancelled and everything drained.
func (a *App) Run(ctx context.Context, roles Roles) error {
	var wg sync.WaitGroup
	start := func(name string, f func(context.Context)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.Log.Info("role started", "role", name)
			f(ctx)
			a.Log.Info("role stopped", "role", name)
		}()
	}
	queues := map[string]*queue.Queue{}
	for _, name := range []string{queue.Realtime, queue.Bulk} {
		q := queue.New(a.Pool, name, a.Cfg.VisibilityTimeout, a.Cfg.MaxAttempts)
		qn := name
		q.DeadLettered = func(tn string, id int64, reason string) {
			a.Log.Warn("message dead-lettered", "queue", qn, "tenant", tn, "message_id", id, "reason", reason)
		}
		queues[name] = q
	}
	if roles.Apply {
		applier := &pipeline.Applier{Registry: pipeline.NewRegistry(30 * time.Second), Metrics: a.Metrics}
		for name, n := range map[string]int{queue.Realtime: a.Cfg.ApplyWorkersRealtime, queue.Bulk: a.Cfg.ApplyWorkersBulk} {
			w := &pipeline.Worker{Pool: a.Pool, Queue: queues[name], Applier: applier, Metrics: a.Metrics, Log: a.Log, MaxGroups: 4, PerGroup: 100}
			n := n
			start("apply-"+name, func(ctx context.Context) { w.RunPool(ctx, n) })
		}
	}
	if roles.Project {
		if a.CH == nil {
			a.Log.Warn("projector disabled: no ClickHouse")
		} else {
			p := &project.Projector{Pool: a.Pool, CH: a.CH, Metrics: a.Metrics, Log: a.Log, Batch: 5000}
			start("projector", p.Run)
		}
	}
	if roles.Classify {
		prov, err := a.Provider()
		if err != nil {
			return err
		}
		if prov != nil {
			s := &classify.Scheduler{Pool: a.Pool, Provider: prov, Metrics: a.Metrics, Log: a.Log,
				Mode: a.Cfg.ClassifierMode, Workers: a.Cfg.ClassifierWorkers, BatchSize: 10}
			start("classifier", s.Run)
		}
	}
	if roles.Janitor {
		start("janitor", func(ctx context.Context) { a.janitor(ctx, queues) })
	}
	var srv *http.Server
	if roles.API {
		srv = &http.Server{Addr: a.Cfg.HTTPAddr, Handler: a.Handler(), ReadHeaderTimeout: 10 * time.Second}
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.Log.Info("http listening", "addr", a.Cfg.HTTPAddr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.Log.Error("http server failed", "err", err)
			}
		}()
	}
	<-ctx.Done()
	a.Log.Info("shutting down: draining in-flight work")
	if srv != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		srv.Shutdown(sctx)
		cancel()
	}
	wg.Wait()
	return nil
}

// Handler is the full HTTP surface.
func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()
	tenants := tenant.NewStore(a.Pool)
	ih := &ingest.Handler{Ingestor: &ingest.Ingestor{Pool: a.Pool}, Tenants: tenants, Limiter: ingest.NewLimiter(),
		Metrics: a.Metrics, Log: a.Log, Shed: a.shed.Load}
	ih.Register(mux)
	(&query.Handler{Pool: a.Pool, CH: a.CH, Tenants: tenants}).Register(mux)
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.Metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := a.Pool.Ping(ctx); err != nil {
			http.Error(w, "postgres: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready"))
	})
	return withRequestLog(a.Log, mux)
}

// janitor: inbox TTL, gauges, and the load-shed flag. Gauges are computed by every
// janitor (cheap reads); deletes only by the leader.
func (a *App) janitor(ctx context.Context, queues map[string]*queue.Queue) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastSweep := time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for name, q := range queues {
			st, err := q.Stats(ctx)
			if err != nil {
				continue
			}
			a.Metrics.QueueDepth.WithLabelValues(name).Set(float64(st.Pending))
			a.Metrics.QueueOldestAge.WithLabelValues(name).Set(st.OldestAge.Seconds())
			if name == queue.Realtime {
				shed := st.OldestAge > a.Cfg.ShedOldestAge
				if shed != a.shed.Load() {
					a.Log.Warn("load shedding changed", "shed", shed, "oldest_realtime_age", st.OldestAge)
				}
				a.shed.Store(shed)
			}
		}
		if time.Since(lastSweep) < 30*time.Second {
			continue
		}
		lastSweep = time.Now()
		// GROUP BY returns no row for a tenant whose backlog emptied, so reset the vectors
		// first or the gauges would freeze at their last non-zero value.
		rows, err := a.Pool.Query(ctx, `SELECT tenant_id, count(*), extract(epoch FROM now() - min(failed_at)) FROM dead_letters GROUP BY 1`)
		if err == nil {
			a.Metrics.DLQDepth.Reset()
			a.Metrics.DLQOldestAge.Reset()
			for rows.Next() {
				var tn string
				var n int64
				var age float64
				if rows.Scan(&tn, &n, &age) == nil {
					a.Metrics.DLQDepth.WithLabelValues(tn).Set(float64(n))
					a.Metrics.DLQOldestAge.WithLabelValues(tn).Set(age)
				}
			}
			rows.Close()
		}
		rows, err = a.Pool.Query(ctx, `SELECT tenant_id, count(*) FROM record_sync WHERE classify_state = 'pending' GROUP BY 1`)
		if err == nil {
			a.Metrics.ClassifyBacklog.Reset()
			for rows.Next() {
				var tn string
				var n int64
				if rows.Scan(&tn, &n) == nil {
					a.Metrics.ClassifyBacklog.WithLabelValues(tn).Set(float64(n))
				}
			}
			rows.Close()
		}
		if lctx, release, ok, err := store.TryLeader(ctx, a.Pool, store.LockJanitor); err == nil && ok {
			// Delivery dedup window: 7 days (Slack retries within an hour; CSV re-uploads are
			// deduped by file hash in `imports` independently of this).
			if tag, err := a.Pool.Exec(lctx, `DELETE FROM inbox WHERE received_at < now() - interval '7 days'`); err == nil && tag.RowsAffected() > 0 {
				a.Log.Info("inbox ttl sweep", "deleted", tag.RowsAffected())
			}
			release()
		}
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(s int) { w.status = s; w.ResponseWriter.WriteHeader(s) }

func withRequestLog(log *slog.Logger, next http.Handler) http.Handler {
	var seq atomic.Uint64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: 200}
		id := r.Header.Get("X-Request-Id")
		if id == "" {
			id = fmt.Sprintf("req-%d-%d", start.UnixNano(), seq.Add(1))
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(sw, r)
		if r.URL.Path == "/metrics" || r.URL.Path == "/healthz" {
			return
		}
		lvl := slog.LevelDebug
		if sw.status >= 500 {
			lvl = slog.LevelError
		}
		log.Log(r.Context(), lvl, "http", "request_id", id, "method", r.Method, "path", r.URL.Path,
			"tenant", r.PathValue("tenant"), "status", sw.status, "dur_ms", time.Since(start).Milliseconds())
	})
}
