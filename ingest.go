// Package ingest normalises source payloads into canonical events and enqueues them with a
// transactional outbox: the delivery-dedup insert and the enqueue commit together (I1).
package ingest

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/model"
	"tributary/internal/queue"
)

// Result of ingesting one event.
type Result string

const (
	Enqueued  Result = "enqueued"
	Duplicate Result = "duplicate" // same delivery key seen before: no effect (I1)
	Conflict  Result = "conflict"  // same Idempotency-Key, different body
)

// ErrConflict is returned with Conflict.
var ErrConflict = errors.New("idempotency key reused with a different request body")

// QueueFor routes sources: bulk imports must not delay realtime traffic (I8).
func QueueFor(src model.Source) string {
	if src == model.SourceCSV {
		return queue.Bulk
	}
	return queue.Realtime
}

// Ingestor writes inbox + queue rows.
type Ingestor struct {
	Pool *pgxpool.Pool
}

// One ingests a single event. bodyHash is compared for Idempotency-Key reuse (JSON API);
// pass "" when the delivery key is source-assigned (Slack event_id).
func (i *Ingestor) One(ctx context.Context, ev *model.FeedbackEvent, bodyHash string) (Result, error) {
	body, err := model.Marshal(ev)
	if err != nil {
		return "", err
	}
	var res Result
	err = pgx.BeginFunc(ctx, i.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO inbox (tenant_id, source, delivery_id, body_hash) VALUES ($1, $2, $3, $4)
			ON CONFLICT DO NOTHING`, ev.TenantID, string(ev.Source), ev.DeliveryID, bodyHash)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			res = Duplicate
			if bodyHash != "" {
				var prev string
				if err := tx.QueryRow(ctx, `SELECT body_hash FROM inbox WHERE tenant_id = $1 AND source = $2 AND delivery_id = $3`,
					ev.TenantID, string(ev.Source), ev.DeliveryID).Scan(&prev); err != nil {
					return err
				}
				if prev != bodyHash {
					res = Conflict
				}
			}
			return nil
		}
		res = Enqueued
		return queue.Send(ctx, tx, QueueFor(ev.Source), []queue.Outgoing{{
			GroupID: ev.GroupID(), TenantID: ev.TenantID, Body: body,
		}})
	})
	if err != nil {
		return "", fmt.Errorf("ingest: %w", err)
	}
	if res == Conflict {
		return res, ErrConflict
	}
	return res, nil
}

// Batch ingests many events of one tenant/source in the caller's txn: one multi-row inbox
// insert, then enqueue only the deliveries that were new. Returns (enqueued, duplicates).
func (i *Ingestor) Batch(ctx context.Context, tx pgx.Tx, evs []*model.FeedbackEvent) (int, int, error) {
	if len(evs) == 0 {
		return 0, 0, nil
	}
	tenants := make([]string, len(evs))
	sources := make([]string, len(evs))
	ids := make([]string, len(evs))
	for k, ev := range evs {
		tenants[k], sources[k], ids[k] = ev.TenantID, string(ev.Source), ev.DeliveryID
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO inbox (tenant_id, source, delivery_id)
		SELECT * FROM unnest($1::text[], $2::text[], $3::text[])
		ON CONFLICT DO NOTHING
		RETURNING tenant_id, source, delivery_id`, tenants, sources, ids)
	if err != nil {
		return 0, 0, err
	}
	fresh := map[[3]string]bool{}
	for rows.Next() {
		var k [3]string
		if err := rows.Scan(&k[0], &k[1], &k[2]); err != nil {
			rows.Close()
			return 0, 0, err
		}
		fresh[k] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, err
	}
	byQueue := map[string][]queue.Outgoing{}
	for _, ev := range evs {
		k := [3]string{ev.TenantID, string(ev.Source), ev.DeliveryID}
		if !fresh[k] {
			continue
		}
		delete(fresh, k) // the same delivery twice in one batch counts once
		body, err := model.Marshal(ev)
		if err != nil {
			return 0, 0, err
		}
		q := QueueFor(ev.Source)
		byQueue[q] = append(byQueue[q], queue.Outgoing{GroupID: ev.GroupID(), TenantID: ev.TenantID, Body: body})
	}
	n := 0
	for q, msgs := range byQueue {
		if err := queue.Send(ctx, tx, q, msgs); err != nil {
			return 0, 0, err
		}
		n += len(msgs)
	}
	return n, len(evs) - n, nil
}
