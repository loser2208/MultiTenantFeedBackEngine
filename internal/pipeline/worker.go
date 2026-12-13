package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/model"
	"tributary/internal/obs"
	"tributary/internal/queue"
)

// Worker drains one queue: receive group leases, apply each message in order, and settle
// (ack the applied prefix, nack the first failure) in the SAME transaction as the applies
// (AckTx, invariant I10). A fenced lease rolls the whole batch back.
type Worker struct {
	Pool      *pgxpool.Pool
	Queue     *queue.Queue
	Applier   *Applier
	Metrics   *obs.Metrics // optional
	Log       *slog.Logger
	MaxGroups int // groups per receive
	PerGroup  int // messages per group per receive
	// OnApplied is an optional hook (tests/experiments) called after commit.
	OnApplied func(ev *model.FeedbackEvent, o Outcome)
}

// RunPool starts n workers and blocks until ctx is cancelled and all in-flight batches
// have settled (graceful drain).
func (w *Worker) RunPool(ctx context.Context, n int) {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.Run(ctx) }()
	}
	wg.Wait()
}

// Run loops until ctx is cancelled. Polling backs off from 5ms to 250ms when idle.
func (w *Worker) Run(ctx context.Context) {
	if w.MaxGroups <= 0 {
		w.MaxGroups = 4
	}
	if w.PerGroup <= 0 {
		w.PerGroup = 50
	}
	idle := 5 * time.Millisecond
	for ctx.Err() == nil {
		leases, err := w.Queue.Receive(ctx, w.MaxGroups, w.PerGroup)
		if err != nil {
			if ctx.Err() == nil {
				w.Log.Error("receive failed", "queue", w.Queue.Name, "err", err)
				sleep(ctx, time.Second)
			}
			continue
		}
		if len(leases) == 0 {
			sleep(ctx, idle)
			idle = min(idle*2, 250*time.Millisecond)
			continue
		}
		idle = 5 * time.Millisecond
		margin := w.Queue.Visibility / 4
		for _, l := range leases {
			// Leases of one receive are processed in turn; one we no longer have time for is
			// given back without penalty instead of expiring (which would count an attempt
			// and could eventually dead-letter a healthy message).
			if time.Until(l.Deadline) < margin {
				rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				if err := w.Queue.Release(rctx, l); err != nil && !errors.Is(err, queue.ErrFenced) {
					w.Log.Warn("release failed", "group", l.GroupID, "err", err)
				}
				cancel()
				continue
			}
			// In-flight work finishes even if shutdown starts: the lease is ours until settled.
			pctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), l.Deadline)
			w.process(pctx, l, l.Deadline.Add(-margin))
			cancel()
		}
	}
}

func (w *Worker) process(ctx context.Context, l *queue.Lease, softDeadline time.Time) {
	start := time.Now()
	type applied struct {
		ev *model.FeedbackEvent
		o  Outcome
	}
	var done []applied
	failed := false
	err := pgx.BeginFunc(ctx, w.Pool, func(tx pgx.Tx) error {
		done = done[:0]
		failed = false
		var ackIDs []int64
		var nack *queue.Nack
		for _, m := range l.Messages {
			// Close to lease expiry: stop and ack the applied prefix (the rest is redelivered
			// immediately) rather than let the whole batch roll back on an expired lease.
			if len(ackIDs) > 0 && time.Now().After(softDeadline) {
				break
			}
			ev, o, err := w.applyOne(ctx, tx, m)
			if err != nil {
				nack = &queue.Nack{Err: fmt.Errorf("message %d: %w", m.ID, err)}
				failed = true
				break
			}
			ackIDs = append(ackIDs, m.ID)
			done = append(done, applied{ev, o})
		}
		return w.Queue.Settle(ctx, tx, l, ackIDs, nack)
	})
	switch {
	case errors.Is(err, queue.ErrFenced):
		w.count(func(m *obs.Metrics) { m.QueueFenced.WithLabelValues(w.Queue.Name, "settle").Inc() })
		w.Log.Warn("lease fenced; batch rolled back and will be redelivered", "queue", w.Queue.Name, "group", l.GroupID)
		return
	case err != nil:
		w.count(func(m *obs.Metrics) { m.ApplyFailures.WithLabelValues(w.Queue.Name).Inc() })
		w.Log.Error("apply batch failed", "queue", w.Queue.Name, "group", l.GroupID, "tenant", l.TenantID, "err", err)
		// Release the lease with backoff so the group isn't stuck until visibility expiry.
		// Fresh context: ctx may be the one that just expired.
		nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if nerr := w.Queue.NackAll(nctx, l, err); nerr != nil && !errors.Is(nerr, queue.ErrFenced) {
			w.Log.Error("nack failed", "err", nerr)
		}
		cancel()
		return
	}
	w.count(func(m *obs.Metrics) {
		m.ApplyLatency.WithLabelValues(w.Queue.Name).Observe(time.Since(start).Seconds())
		for _, a := range done {
			m.ApplyOutcomes.WithLabelValues(w.Queue.Name, string(a.o)).Inc()
		}
	})
	if len(done) < len(l.Messages) && failed {
		w.count(func(m *obs.Metrics) { m.ApplyFailures.WithLabelValues(w.Queue.Name).Inc() })
		w.Log.Warn("partial batch: prefix acked, failing message scheduled for retry",
			"queue", w.Queue.Name, "group", l.GroupID, "acked", len(done), "of", len(l.Messages))
	}
	if w.OnApplied != nil {
		for _, a := range done {
			w.OnApplied(a.ev, a.o)
		}
	}
}

// applyOne runs inside a savepoint so a failing message doesn't poison the applied prefix.
// Panics are converted to errors (the message will be retried and eventually dead-lettered).
func (w *Worker) applyOne(ctx context.Context, tx pgx.Tx, m queue.Message) (ev *model.FeedbackEvent, o Outcome, err error) {
	var sp pgx.Tx
	defer func() {
		if r := recover(); r != nil {
			// Roll the savepoint back, or the half-applied message would commit with the
			// batch (e.g. records updated but record_sync not).
			if sp != nil {
				_ = sp.Rollback(ctx)
			}
			ev, o, err = nil, "", fmt.Errorf("panic: %v", r)
		}
	}()
	ev, err = model.Unmarshal(m.Body)
	if err != nil {
		return nil, "", err
	}
	sp, err = tx.Begin(ctx)
	if err != nil {
		return nil, "", err
	}
	o, err = w.Applier.Apply(ctx, sp, ev)
	if err != nil {
		_ = sp.Rollback(ctx)
		return nil, "", err
	}
	return ev, o, sp.Commit(ctx)
}

func (w *Worker) count(f func(*obs.Metrics)) {
	if w.Metrics != nil {
		f(w.Metrics)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
