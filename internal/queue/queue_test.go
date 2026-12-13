package queue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/queue"
	"tributary/internal/testutil"
)

func send(t *testing.T, pool *pgxpool.Pool, q string, msgs ...queue.Outgoing) {
	t.Helper()
	if err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		return queue.Send(context.Background(), tx, q, msgs)
	}); err != nil {
		t.Fatal(err)
	}
}

func out(group, body string) queue.Outgoing {
	return queue.Outgoing{GroupID: group, TenantID: "t1", Body: []byte(body)}
}

func bodies(l *queue.Lease) []string {
	var s []string
	for _, m := range l.Messages {
		s = append(s, string(m.Body))
	}
	return s
}

func TestOrderWithinGroupAndAck(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	q := queue.New(pool, queue.Realtime, 10*time.Second, 5)
	send(t, pool, q.Name, out("g1", "a"), out("g2", "x"), out("g1", "b"))
	send(t, pool, q.Name, out("g1", "c"))

	leases, err := q.Receive(ctx, 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(leases) != 2 {
		t.Fatalf("want 2 leases, got %d", len(leases))
	}
	for _, l := range leases {
		if l.GroupID == "g1" && fmt.Sprint(bodies(l)) != "[a b c]" {
			t.Fatalf("g1 order: %v", bodies(l))
		}
	}
	// A leased group is not handed out again.
	again, _ := q.Receive(ctx, 10, 10)
	if len(again) != 0 {
		t.Fatalf("leased groups re-delivered: %d", len(again))
	}
	for _, l := range leases {
		if err := q.Ack(ctx, l); err != nil {
			t.Fatal(err)
		}
	}
	var groups, msgs int
	pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM queue_groups), (SELECT count(*) FROM queue_messages)`).Scan(&groups, &msgs)
	if groups != 0 || msgs != 0 {
		t.Fatalf("queue not empty after ack: groups=%d msgs=%d", groups, msgs)
	}
}

// I5: a consumer whose lease expired cannot ack or nack; its apply is rolled back.
func TestFencing(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	q := queue.New(pool, queue.Realtime, 300*time.Millisecond, 5)
	send(t, pool, q.Name, out("g", "1"), out("g", "2"))

	zombie, _ := q.Receive(ctx, 1, 10)
	time.Sleep(400 * time.Millisecond) // lease expires
	fresh, _ := q.Receive(ctx, 1, 10)
	if len(zombie) != 1 || len(fresh) != 1 {
		t.Fatalf("leases: zombie=%d fresh=%d", len(zombie), len(fresh))
	}

	// The zombie does side-effect work in the same txn, then tries to ack: both must roll back.
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO tenants (id, name, api_key_hash) VALUES ('zombie-effect', 'z', 'z')`); err != nil {
			return err
		}
		return q.Settle(ctx, tx, zombie[0], []int64{zombie[0].Messages[0].ID}, nil)
	})
	if !errors.Is(err, queue.ErrFenced) {
		t.Fatalf("zombie ack: want ErrFenced, got %v", err)
	}
	var n int
	pool.QueryRow(ctx, `SELECT count(*) FROM tenants WHERE id = 'zombie-effect'`).Scan(&n)
	if n != 0 {
		t.Fatal("zombie side effect committed")
	}
	if err := q.NackAll(ctx, zombie[0], errors.New("x")); !errors.Is(err, queue.ErrFenced) {
		t.Fatalf("zombie nack: want ErrFenced, got %v", err)
	}
	// The expired lease counted as a failed attempt, so the retry is head-only.
	if fmt.Sprint(bodies(fresh[0])) != "[1]" {
		t.Fatalf("retry after an expired lease must be head-only, got %v", bodies(fresh[0]))
	}
	if err := q.Ack(ctx, fresh[0]); err != nil {
		t.Fatalf("fresh ack: %v", err)
	}
	rest, _ := q.Receive(ctx, 1, 10)
	if len(rest) != 1 || fmt.Sprint(bodies(rest[0])) != "[2]" {
		t.Fatalf("remaining message: %v", rest)
	}
	if err := q.Ack(ctx, rest[0]); err != nil {
		t.Fatal(err)
	}
	pool.QueryRow(ctx, `SELECT count(*) FROM queue_messages`).Scan(&n)
	if n != 0 {
		t.Fatalf("messages left: %d", n)
	}
}

// I4 / ADR-001: a producer that allocated a lower id but commits later must not be skipped.
func TestOutOfOrderCommitNotLost(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	q := queue.New(pool, queue.Realtime, 10*time.Second, 5)

	slow, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// slow allocates the lower id (different group, so it doesn't block the fast producer).
	if err := queue.Send(ctx, slow, q.Name, []queue.Outgoing{out("A", "early-id")}); err != nil {
		t.Fatal(err)
	}
	send(t, pool, q.Name, out("B", "late-id"))

	leases, _ := q.Receive(ctx, 10, 10)
	if len(leases) != 1 || string(leases[0].Messages[0].Body) != "late-id" {
		t.Fatalf("expected only the committed message, got %v", leases)
	}
	if err := q.Ack(ctx, leases[0]); err != nil {
		t.Fatal(err)
	}
	if err := slow.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	leases, _ = q.Receive(ctx, 10, 10)
	if len(leases) != 1 || string(leases[0].Messages[0].Body) != "early-id" {
		t.Fatalf("early-id message lost: %v", leases)
	}
}

// A message that keeps failing (or crashes the consumer, so no nack ever runs) ends up in
// the DLQ, and the rest of its group keeps flowing.
func TestPoisonGoesToDLQ(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	q := queue.New(pool, queue.Realtime, 100*time.Millisecond, 3)
	var dead atomic.Int32
	q.DeadLettered = func(string, int64, string) { dead.Add(1) }
	send(t, pool, q.Name, out("g", "poison"), out("g", "good"))

	for i := 0; i < 3; i++ { // simulate a consumer that crashes: receive, never settle
		ls, _ := q.Receive(ctx, 1, 1)
		if len(ls) != 1 || string(ls[0].Messages[0].Body) != "poison" {
			t.Fatalf("attempt %d: unexpected %v", i, ls)
		}
		time.Sleep(120 * time.Millisecond)
	}
	ls, _ := q.Receive(ctx, 1, 10)
	if len(ls) != 1 || fmt.Sprint(bodies(ls[0])) != "[good]" {
		t.Fatalf("after DLQ, want [good], got %v", ls)
	}
	if dead.Load() != 1 {
		t.Fatalf("dead-letter callback count %d", dead.Load())
	}
	dl, _ := queue.ListDead(ctx, pool, "", 10)
	if len(dl) != 1 || string(dl[0].Body) != "poison" || dl[0].Attempts != 3 {
		t.Fatalf("dead letters: %+v", dl)
	}
	q.Ack(ctx, ls[0])
	n, err := queue.ReplayDead(ctx, pool, "t1", nil)
	if err != nil || n != 1 {
		t.Fatalf("replay: n=%d err=%v", n, err)
	}
	ls, _ = q.Receive(ctx, 1, 10)
	if len(ls) != 1 || string(ls[0].Messages[0].Body) != "poison" {
		t.Fatalf("replayed message not delivered: %v", ls)
	}
}

// Nack after a successful prefix: the prefix is acked, the failing message is retried later.
func TestPartialAckThenNack(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	q := queue.New(pool, queue.Realtime, 10*time.Second, 5)
	send(t, pool, q.Name, out("g", "1"), out("g", "2"), out("g", "3"))
	ls, _ := q.Receive(ctx, 1, 10)
	l := ls[0]
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return q.Settle(ctx, tx, l, []int64{l.Messages[0].ID}, &queue.Nack{Err: errors.New("boom"), Delay: 50 * time.Millisecond})
	})
	if err != nil {
		t.Fatal(err)
	}
	if ls, _ := q.Receive(ctx, 1, 10); len(ls) != 0 {
		t.Fatal("group should be delayed by backoff")
	}
	time.Sleep(80 * time.Millisecond)
	ls, _ = q.Receive(ctx, 1, 10)
	// The failing message is retried alone (head-only) so it can't take healthy ones down with it.
	if len(ls) != 1 || fmt.Sprint(bodies(ls[0])) != "[2]" || ls[0].Attempts != 2 {
		t.Fatalf("retry: %v attempts=%d", bodies(ls[0]), ls[0].Attempts)
	}
}

// Many consumers, many producers: every message delivered and acked exactly once per
// successful settle, per-group order preserved, no group leased twice at once.
func TestConcurrentConsumers(t *testing.T) {
	pool := testutil.PG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q := queue.New(pool, queue.Realtime, 5*time.Second, 5)
	const groups, perGroup = 50, 40

	var wg sync.WaitGroup
	for p := 0; p < 5; p++ { // producers interleave across groups
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perGroup; i++ {
				var msgs []queue.Outgoing
				for g := p; g < groups; g += 5 {
					msgs = append(msgs, out(fmt.Sprintf("g%02d", g), fmt.Sprint(i)))
				}
				send(t, pool, q.Name, msgs...)
			}
		}(p)
	}

	var mu sync.Mutex
	seen := map[string][]string{}
	active := map[string]bool{}
	var total atomic.Int32
	for c := 0; c < 8; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for total.Load() < groups*perGroup && ctx.Err() == nil {
				ls, err := q.Receive(ctx, 3, 7)
				if err != nil {
					t.Error(err)
					return
				}
				for _, l := range ls {
					mu.Lock()
					if active[l.GroupID] {
						t.Errorf("group %s leased twice concurrently", l.GroupID)
					}
					active[l.GroupID] = true
					seen[l.GroupID] = append(seen[l.GroupID], bodies(l)...)
					mu.Unlock()
					total.Add(int32(len(l.Messages)))
					if err := q.Ack(ctx, l); err != nil {
						t.Error(err)
					}
					mu.Lock()
					active[l.GroupID] = false
					mu.Unlock()
				}
				if len(ls) == 0 {
					time.Sleep(2 * time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
	if got := total.Load(); got != groups*perGroup {
		t.Fatalf("delivered %d, want %d", got, groups*perGroup)
	}
	for g, b := range seen {
		for i := range b {
			if b[i] != fmt.Sprint(i) {
				t.Fatalf("group %s out of order: %v", g, b)
			}
		}
	}
}

// After a failed attempt the group is retried head-only, so a healthy prefix can never be
// dead-lettered because of another message's failure; progress restores full batches.
func TestRetryIsHeadOnly(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	q := queue.New(pool, queue.Realtime, 10*time.Second, 5)
	send(t, pool, q.Name, out("g", "a"), out("g", "b"), out("g", "c"))
	ls, _ := q.Receive(ctx, 1, 10)
	if len(ls) != 1 || len(ls[0].Messages) != 3 {
		t.Fatalf("first receive: %v", ls)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return q.Settle(ctx, tx, ls[0], nil, &queue.Nack{Err: errors.New("boom"), Delay: time.Millisecond})
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	ls, _ = q.Receive(ctx, 1, 10)
	if len(ls) != 1 || fmt.Sprint(bodies(ls[0])) != "[a]" {
		t.Fatalf("retry after failure must be head-only, got %v", bodies(ls[0]))
	}
	if err := q.Ack(ctx, ls[0]); err != nil {
		t.Fatal(err)
	}
	ls, _ = q.Receive(ctx, 1, 10)
	if len(ls) != 1 || fmt.Sprint(bodies(ls[0])) != "[b c]" {
		t.Fatalf("after progress, full batches again: got %v", ls)
	}
	// A lease we never processed is released without counting an attempt.
	if err := q.Release(ctx, ls[0]); err != nil {
		t.Fatal(err)
	}
	ls, _ = q.Receive(ctx, 1, 10)
	if len(ls) != 1 || ls[0].Attempts != 1 || len(ls[0].Messages) != 2 {
		t.Fatalf("release must not count an attempt: %+v", ls[0])
	}
}
