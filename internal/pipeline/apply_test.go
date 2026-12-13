package pipeline_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/model"
	"tributary/internal/pipeline"
	"tributary/internal/testutil"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ev(v int64, text string, deleted bool) *model.FeedbackEvent {
	return &model.FeedbackEvent{
		TenantID: "acme", Source: model.SourceGeneric, ExternalID: "obj-1",
		DeliveryID: "d" + text, Version: model.Version{TS: v}, Text: text, Deleted: deleted,
		CreatedAt: t0, ReceivedAt: t0, Attrs: map[string]model.AttrValue{},
	}
}

func apply(t *testing.T, pool *pgxpool.Pool, a *pipeline.Applier, e *model.FeedbackEvent) pipeline.Outcome {
	t.Helper()
	var o pipeline.Outcome
	err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		var err error
		o, err = a.Apply(context.Background(), tx, e)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return o
}

type row struct {
	text      string
	deleted   bool
	vts       int64
	rev       int64
	state     string
	createdAt time.Time
}

func read(t *testing.T, pool *pgxpool.Pool) row {
	t.Helper()
	var r row
	err := pool.QueryRow(context.Background(), `
		SELECT r.text, r.deleted, r.v_ts, s.row_rev, s.classify_state, r.created_at
		FROM records r JOIN record_sync s USING (tenant_id, record_id)`).Scan(&r.text, &r.deleted, &r.vts, &r.rev, &r.state, &r.createdAt)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Review round 2, M1: v1=A, v3=A (no-op), late v2=B must NOT win.
func TestNoopStillAdvancesVersion(t *testing.T) {
	pool := testutil.PG(t)
	a := &pipeline.Applier{}
	if o := apply(t, pool, a, ev(1, "A", false)); o != pipeline.Applied {
		t.Fatal(o)
	}
	if o := apply(t, pool, a, ev(3, "A", false)); o != pipeline.Noop {
		t.Fatal(o)
	}
	if o := apply(t, pool, a, ev(2, "B", false)); o != pipeline.Stale {
		t.Fatalf("late v2 must be stale, got %s", o)
	}
	r := read(t, pool)
	if r.text != "A" || r.vts != 3 || r.rev != 1 {
		t.Fatalf("got %+v", r)
	}
}

func TestTombstoneNotResurrected(t *testing.T) {
	pool := testutil.PG(t)
	a := &pipeline.Applier{}
	apply(t, pool, a, ev(5, "hello", false))
	if o := apply(t, pool, a, ev(9, "", true)); o != pipeline.Tombstone {
		t.Fatal(o)
	}
	if o := apply(t, pool, a, ev(7, "late edit", false)); o != pipeline.Stale {
		t.Fatalf("late edit after delete: %s", o)
	}
	r := read(t, pool)
	if !r.deleted || r.text != "" || r.state != "none" || r.rev != 2 {
		t.Fatalf("got %+v", r)
	}
}

// A delete that arrives before the create it deletes still wins.
func TestDeleteBeforeCreate(t *testing.T) {
	pool := testutil.PG(t)
	a := &pipeline.Applier{}
	if o := apply(t, pool, a, ev(9, "", true)); o != pipeline.Tombstone {
		t.Fatal(o)
	}
	if o := apply(t, pool, a, ev(5, "hello", false)); o != pipeline.Stale {
		t.Fatal(o)
	}
	if r := read(t, pool); !r.deleted {
		t.Fatalf("resurrected: %+v", r)
	}
}

func TestContentChangeMarksPendingAndClearsClassification(t *testing.T) {
	pool := testutil.PG(t)
	a := &pipeline.Applier{}
	apply(t, pool, a, ev(1, "A", false))
	pool.Exec(context.Background(), `UPDATE records SET category = 'bug', class_content_hash = content_hash`)
	pool.Exec(context.Background(), `UPDATE record_sync SET classify_state = 'done'`)

	e := ev(2, "B", false)
	e.CreatedAt = t0.Add(time.Hour) // created_at is write-once
	apply(t, pool, a, e)
	r := read(t, pool)
	if r.state != "pending" || r.rev != 2 || !r.createdAt.Equal(t0) {
		t.Fatalf("got %+v", r)
	}
	var cat string
	pool.QueryRow(context.Background(), `SELECT category FROM records`).Scan(&cat)
	if cat != "" {
		t.Fatal("stale classification survived a content change (I7)")
	}

	// Attribute-only change: row changes (rev++) but no re-classification.
	pool.Exec(context.Background(), `UPDATE record_sync SET classify_state = 'done'`)
	e3 := ev(3, "B", false)
	e3.Attrs["plan"] = model.StringAttr("pro")
	if o := apply(t, pool, a, e3); o != pipeline.Applied {
		t.Fatal(o)
	}
	if r := read(t, pool); r.state != "done" || r.rev != 3 {
		t.Fatalf("attr-only change: %+v", r)
	}
}

// Attributes are replaced as a full snapshot, and a type change moves the key between maps.
func TestAttrsFullSnapshotAndTypeDrift(t *testing.T) {
	pool := testutil.PG(t)
	ctx := context.Background()
	pool.Exec(ctx, `INSERT INTO tenants (id, name, api_key_hash) VALUES ('acme', 'Acme', 'x')`)
	pool.Exec(ctx, `INSERT INTO attribute_registry VALUES ('acme', 'seats', 'number')`)
	a := &pipeline.Applier{Registry: pipeline.NewRegistry(time.Minute)}

	e1 := ev(1, "A", false)
	e1.Attrs = map[string]model.AttrValue{"seats": model.NumberAttr(10), "plan": model.StringAttr("pro")}
	apply(t, pool, a, e1)
	e2 := ev(2, "A", false)
	e2.Attrs = map[string]model.AttrValue{"seats": model.StringAttr("ten")} // drift + plan removed
	apply(t, pool, a, e2)

	var s, n string
	pool.QueryRow(ctx, `SELECT attrs_s::text, attrs_n::text FROM records`).Scan(&s, &n)
	if s != `{"seats": "ten"}` || n != `{}` {
		t.Fatalf("attrs_s=%s attrs_n=%s", s, n)
	}
}
