// Package queue is an SQS-FIFO-shaped message-group queue on Postgres.
//
// Semantics (see docs/adr/001 and 002):
//   - Messages belong to a group. Within a group, delivery follows enqueue *commit* order
//     (the group row lock taken by Send serialises id allocation per group). Across groups,
//     delivery is concurrent.
//   - A consumer leases a whole group (Receive) and gets a receipt. Only the holder of a live
//     receipt can settle (ack/nack) — an expired receipt is fenced (invariant I5).
//   - Ack deletes specific message ids, never "everything below offset N", so out-of-order
//     commits of concurrent producers can never cause a skipped message (invariant I4).
//   - attempts counts receives of the current head without progress; past MaxAttempts the
//     head is dead-lettered inside Receive, so even a message that crashes the process
//     (no Nack ever runs) ends up in the DLQ.
package queue

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrFenced is returned when settling with a receipt that is no longer live.
var ErrFenced = errors.New("queue: receipt expired or superseded (fenced)")

// Names of the two queues: realtime traffic must not wait behind bulk imports (I8).
const (
	Realtime = "realtime"
	Bulk     = "bulk"
)

// Outgoing is a message to enqueue.
type Outgoing struct {
	GroupID  string
	TenantID string
	Body     []byte
}

// Message is a delivered message.
type Message struct {
	ID         int64
	Body       []byte
	EnqueuedAt time.Time
}

// Lease is a group leased to one consumer.
type Lease struct {
	Queue    string
	GroupID  string
	TenantID string
	Receipt  string
	Attempts int
	Messages []Message
	// Deadline is a conservative local estimate of lease expiry (taken before the receive
	// query ran, so it is never later than the server's). Work must settle before it.
	Deadline time.Time
}

// Queue is a handle on one named queue.
type Queue struct {
	pool        *pgxpool.Pool
	Name        string
	Visibility  time.Duration
	MaxAttempts int
	// DeadLettered is called (outside the txn) for each message moved to the DLQ.
	DeadLettered func(tenant string, msgID int64, reason string)
}

func New(pool *pgxpool.Pool, name string, visibility time.Duration, maxAttempts int) *Queue {
	return &Queue{pool: pool, Name: name, Visibility: visibility, MaxAttempts: maxAttempts}
}

// Send enqueues messages inside the caller's transaction (transactional outbox).
// Messages are sorted by group so concurrent multi-group senders lock group rows in the
// same order and cannot deadlock. The group upsert precedes the message insert so the
// group row lock serialises id allocation within a group.
func Send(ctx context.Context, tx pgx.Tx, queue string, msgs []Outgoing) error {
	if len(msgs) == 0 {
		return nil
	}
	sorted := make([]Outgoing, len(msgs))
	copy(sorted, msgs)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].GroupID < sorted[j].GroupID })
	b := &pgx.Batch{}
	for _, m := range sorted {
		b.Queue(`INSERT INTO queue_groups (queue, group_id, tenant_id, pending, ready_at)
		         VALUES ($1, $2, $3, 1, now())
		         ON CONFLICT (queue, group_id) DO UPDATE SET pending = queue_groups.pending + 1`,
			queue, m.GroupID, m.TenantID)
		b.Queue(`INSERT INTO queue_messages (queue, group_id, tenant_id, body) VALUES ($1, $2, $3, $4)`,
			queue, m.GroupID, m.TenantID, m.Body)
	}
	return tx.SendBatch(ctx, b).Close()
}

// Receive leases up to maxGroups ready groups and returns up to perGroup messages of each,
// in order. Groups are served oldest-ready first; a group goes to the back of the line
// after each settle, so a hot group cannot monopolise a worker.
func (q *Queue) Receive(ctx context.Context, maxGroups, perGroup int) ([]*Lease, error) {
	deadline := time.Now().Add(q.Visibility)
	var leases []*Lease
	var dead []deadInfo
	err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		leases, dead = nil, nil
		rows, err := tx.Query(ctx, `
			WITH g AS (
				SELECT queue, group_id FROM queue_groups
				WHERE queue = $1 AND pending > 0 AND ready_at <= now()
				ORDER BY ready_at
				LIMIT $2
				FOR UPDATE SKIP LOCKED
			)
			UPDATE queue_groups qg
			SET receipt = gen_random_uuid(), ready_at = now() + $3::interval, attempts = qg.attempts + 1
			FROM g
			WHERE qg.queue = g.queue AND qg.group_id = g.group_id
			RETURNING qg.group_id, qg.tenant_id, qg.receipt::text, qg.attempts, qg.last_error`,
			q.Name, maxGroups, q.Visibility.String())
		if err != nil {
			return err
		}
		type leased struct {
			l       *Lease
			lastErr string
		}
		var got []leased
		for rows.Next() {
			l := &Lease{Queue: q.Name, Deadline: deadline}
			var lastErr string
			if err := rows.Scan(&l.GroupID, &l.TenantID, &l.Receipt, &l.Attempts, &lastErr); err != nil {
				return err
			}
			got = append(got, leased{l, lastErr})
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Dead-letter heads that have been received too many times without progress.
		for _, g := range got {
			if g.l.Attempts <= q.MaxAttempts {
				leases = append(leases, g.l)
				continue
			}
			reason := g.lastErr
			if reason == "" {
				reason = fmt.Sprintf("exceeded %d receives without ack (consumer crashed or timed out)", q.MaxAttempts)
			}
			var msgID int64
			err := tx.QueryRow(ctx, `
				WITH head AS (
					DELETE FROM queue_messages
					WHERE id = (SELECT id FROM queue_messages WHERE queue = $1 AND group_id = $2 ORDER BY id LIMIT 1)
					RETURNING id, queue, group_id, tenant_id, body, enqueued_at
				)
				INSERT INTO dead_letters (queue, group_id, tenant_id, message_id, body, error, attempts, enqueued_at)
				SELECT queue, group_id, tenant_id, id, body, $3, $4, enqueued_at FROM head
				RETURNING message_id`, q.Name, g.l.GroupID, reason, g.l.Attempts-1).Scan(&msgID)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			removed := 0
			if err == nil {
				removed = 1
				dead = append(dead, deadInfo{g.l.TenantID, msgID, reason})
			}
			var pending int
			if err := tx.QueryRow(ctx, `
				UPDATE queue_groups SET pending = pending - $3, attempts = 1, last_error = ''
				WHERE queue = $1 AND group_id = $2 RETURNING pending`,
				q.Name, g.l.GroupID, removed).Scan(&pending); err != nil {
				return err
			}
			if pending <= 0 {
				if _, err := tx.Exec(ctx, `DELETE FROM queue_groups WHERE queue = $1 AND group_id = $2`, q.Name, g.l.GroupID); err != nil {
					return err
				}
				continue
			}
			g.l.Attempts = 1
			leases = append(leases, g.l)
		}
		if len(leases) == 0 {
			return nil
		}
		ids := make([]string, len(leases))
		limits := make([]int32, len(leases))
		byGroup := make(map[string]*Lease, len(leases))
		for i, l := range leases {
			ids[i] = l.GroupID
			byGroup[l.GroupID] = l
			// A group that already failed is retried head-only: the culprit is isolated and a
			// healthy prefix is never dead-lettered for another message's failure.
			limits[i] = int32(perGroup)
			if l.Attempts > 1 {
				limits[i] = 1
			}
		}
		mrows, err := tx.Query(ctx, `
			SELECT m.group_id, m.id, m.body, m.enqueued_at
			FROM unnest($2::text[], $3::int[]) AS g(group_id, lim)
			CROSS JOIN LATERAL (
				SELECT group_id, id, body, enqueued_at FROM queue_messages
				WHERE queue = $1 AND group_id = g.group_id
				ORDER BY id LIMIT g.lim
			) m
			ORDER BY m.group_id, m.id`, q.Name, ids, limits)
		if err != nil {
			return err
		}
		defer mrows.Close()
		for mrows.Next() {
			var gid string
			var m Message
			if err := mrows.Scan(&gid, &m.ID, &m.Body, &m.EnqueuedAt); err != nil {
				return err
			}
			byGroup[gid].Messages = append(byGroup[gid].Messages, m)
		}
		if err := mrows.Err(); err != nil {
			return err
		}
		// Self-heal a pending counter that drifted (should not happen; reconcile reports it).
		out := leases[:0]
		for _, l := range leases {
			if len(l.Messages) > 0 {
				out = append(out, l)
				continue
			}
			if _, err := tx.Exec(ctx, `DELETE FROM queue_groups WHERE queue = $1 AND group_id = $2`, q.Name, l.GroupID); err != nil {
				return err
			}
		}
		leases = out
		return nil
	})
	if err != nil {
		return nil, err
	}
	if q.DeadLettered != nil {
		for _, d := range dead {
			q.DeadLettered(d.tenant, d.msgID, d.reason)
		}
	}
	return leases, nil
}

type deadInfo struct {
	tenant string
	msgID  int64
	reason string
}

// Nack describes a failure of the first un-acked message.
type Nack struct {
	Err error
	// Delay overrides the computed backoff when > 0.
	Delay time.Duration
}

// Settle acks ackIDs and, if nack != nil, schedules a retry of the rest of the group with
// backoff — all inside tx, fenced by the lease's receipt. Settle releases the lease.
// Using the same tx as the apply (AckTx, invariant I10) makes apply+ack atomic: a fenced
// zombie's apply is rolled back together with its ack.
func (q *Queue) Settle(ctx context.Context, tx pgx.Tx, l *Lease, ackIDs []int64, nack *Nack) error {
	var attempts int
	err := tx.QueryRow(ctx, `
		SELECT attempts FROM queue_groups
		WHERE queue = $1 AND group_id = $2 AND receipt = $3::uuid AND ready_at > clock_timestamp()
		FOR UPDATE`, q.Name, l.GroupID, l.Receipt).Scan(&attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrFenced
	}
	if err != nil {
		return err
	}
	removed := int64(0)
	if len(ackIDs) > 0 {
		tag, err := tx.Exec(ctx, `DELETE FROM queue_messages WHERE queue = $1 AND group_id = $2 AND id = ANY($3)`,
			q.Name, l.GroupID, ackIDs)
		if err != nil {
			return err
		}
		removed = tag.RowsAffected()
	}
	var pending int
	if nack == nil {
		err = tx.QueryRow(ctx, `
			UPDATE queue_groups
			SET pending = pending - $3, attempts = 0, last_error = '', receipt = NULL, ready_at = now()
			WHERE queue = $1 AND group_id = $2 RETURNING pending`,
			q.Name, l.GroupID, removed).Scan(&pending)
	} else {
		// If the prefix made progress, the failing message is the new head and has been
		// attempted once; otherwise keep the count Receive already incremented.
		if removed > 0 {
			attempts = 1
		}
		delay := nack.Delay
		if delay <= 0 {
			delay = Backoff(attempts)
		}
		msg := ""
		if nack.Err != nil {
			msg = nack.Err.Error()
			if len(msg) > 2000 {
				msg = msg[:2000]
			}
		}
		err = tx.QueryRow(ctx, `
			UPDATE queue_groups
			SET pending = pending - $3, attempts = $4, last_error = $5, receipt = NULL,
			    ready_at = now() + $6::interval
			WHERE queue = $1 AND group_id = $2 RETURNING pending`,
			q.Name, l.GroupID, removed, attempts, msg, delay.String()).Scan(&pending)
	}
	if err != nil {
		return err
	}
	if pending <= 0 {
		_, err = tx.Exec(ctx, `DELETE FROM queue_groups WHERE queue = $1 AND group_id = $2 AND pending <= 0`, q.Name, l.GroupID)
	}
	return err
}

// Ack acks all of a lease's messages in its own transaction.
func (q *Queue) Ack(ctx context.Context, l *Lease) error {
	ids := make([]int64, len(l.Messages))
	for i, m := range l.Messages {
		ids[i] = m.ID
	}
	return pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error { return q.Settle(ctx, tx, l, ids, nil) })
}

// Release gives a lease back without counting an attempt (the consumer never tried it,
// e.g. it ran out of lease time on earlier groups of the same receive).
func (q *Queue) Release(ctx context.Context, l *Lease) error {
	return pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error { return q.Settle(ctx, tx, l, nil, nil) })
}

// NackAll schedules a retry of the whole lease in its own transaction.
func (q *Queue) NackAll(ctx context.Context, l *Lease, cause error) error {
	return pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error { return q.Settle(ctx, tx, l, nil, &Nack{Err: cause}) })
}

// Backoff is exponential with full jitter: base 200ms, cap 30s.
func Backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	ceil := 200 * time.Millisecond << min(attempt-1, 8)
	if ceil > 30*time.Second {
		ceil = 30 * time.Second
	}
	return time.Duration(rand.Int64N(int64(ceil))) + time.Millisecond
}

// Stats is a point-in-time view used for metrics and load shedding.
type Stats struct {
	Pending   int64
	OldestAge time.Duration
}

func (q *Queue) Stats(ctx context.Context) (Stats, error) {
	var s Stats
	if err := q.pool.QueryRow(ctx, `SELECT coalesce(sum(pending), 0) FROM queue_groups WHERE queue = $1 AND pending > 0`, q.Name).Scan(&s.Pending); err != nil {
		return s, err
	}
	var oldest *time.Time
	// Oldest message of a group that isn't failing: one poisoned group retrying with backoff
	// must not look like system-wide overload (it would shed every tenant's ingest).
	err := q.pool.QueryRow(ctx, `
		SELECT m.enqueued_at FROM queue_messages m
		JOIN queue_groups g ON g.queue = m.queue AND g.group_id = m.group_id
		WHERE m.queue = $1 AND g.attempts <= 1
		ORDER BY m.id LIMIT 1`, q.Name).Scan(&oldest)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return s, err
	}
	if oldest != nil {
		s.OldestAge = time.Since(*oldest)
	}
	return s, nil
}

// DeadLetter is a row of the DLQ.
type DeadLetter struct {
	ID         int64
	Queue      string
	GroupID    string
	TenantID   string
	MessageID  int64
	Error      string
	Attempts   int
	EnqueuedAt time.Time
	FailedAt   time.Time
	Body       []byte
}

// ListDead returns dead letters, newest first, optionally for one tenant.
func ListDead(ctx context.Context, pool *pgxpool.Pool, tenant string, limit int) ([]DeadLetter, error) {
	rows, err := pool.Query(ctx, `
		SELECT id, queue, group_id, tenant_id, message_id, error, attempts, enqueued_at, failed_at, body
		FROM dead_letters WHERE ($1 = '' OR tenant_id = $1) ORDER BY id DESC LIMIT $2`, tenant, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (DeadLetter, error) {
		var d DeadLetter
		err := r.Scan(&d.ID, &d.Queue, &d.GroupID, &d.TenantID, &d.MessageID, &d.Error, &d.Attempts, &d.EnqueuedAt, &d.FailedAt, &d.Body)
		return d, err
	})
}

// ReplayDead moves dead letters back onto their queue (appended to their group, so a
// replayed old message is still subject to the version guard). Returns the count moved.
func ReplayDead(ctx context.Context, pool *pgxpool.Pool, tenant string, ids []int64) (int, error) {
	n := 0
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			DELETE FROM dead_letters
			WHERE ($1 = '' OR tenant_id = $1) AND (coalesce(cardinality($2::bigint[]), 0) = 0 OR id = ANY($2))
			RETURNING queue, group_id, tenant_id, body`, tenant, ids)
		if err != nil {
			return err
		}
		byQueue := map[string][]Outgoing{}
		for rows.Next() {
			var qn string
			var o Outgoing
			if err := rows.Scan(&qn, &o.GroupID, &o.TenantID, &o.Body); err != nil {
				return err
			}
			byQueue[qn] = append(byQueue[qn], o)
			n++
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for qn, msgs := range byQueue {
			if err := Send(ctx, tx, qn, msgs); err != nil {
				return err
			}
		}
		return nil
	})
	return n, err
}
