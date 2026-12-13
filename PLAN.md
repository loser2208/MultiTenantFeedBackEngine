# Tributary — Scope & Plan (v3, final)

> Multi-tenant customer-feedback ingestion and classification engine in Go.
> Portfolio project for Enterpret's *Backend Member of Technical Staff* role.
> v3 = v1 + two review rounds (changelogs at the bottom). This is the build spec.

---

## 1. Pitch

Enterpret ingests feedback from many sources, classifies it with LLMs into a per-customer
taxonomy, and stores it in KOSH (a knowledge graph on ClickHouse, schema-on-write with typed
column suffixes, fed by an event queue partitioned by customer+object, with version-number
conflict resolution). Tributary is a small, **working, measured** version of that backbone.
It is deliberately narrow: every mechanism exists to protect a named invariant, and every
claim has a test or a benchmark behind it.

## 2. Invariants and which layer protects each

| # | Invariant | Protected by | Caveats / not protected by |
|---|---|---|---|
| I1 | A retried delivery has no extra effect (no extra message, no re-classification) | **Delivery dedup**: `inbox` PK `(tenant, source, delivery_id)` inserted in the same txn as the enqueue (transactional outbox) | Holds within the inbox TTL (7 d). A re-exported CSV with new delivery keys creates extra, stale, harmless messages |
| I2 | A record converges to the **max-version** state regardless of order, duplicates, retries | **Version guard** `WHERE (v_ts,v_tb) < ($ts,$tb)`, always writing the version when it passes; **full-snapshot events** (no patches) | Queue order (= ingest commit order, not source order). The no-op skip suppresses only *side effects*, never the version write |
| I3 | A deleted record is never resurrected by a late write | **Versioned tombstones**; `deleted` change is never a no-op | Hard deletes |
| I4 | No enqueued message is lost | **Per-message ack** (`DELETE … WHERE id = ANY`) under a valid receipt; `pending` decremented by rows actually deleted | Offset commits (ADR-001) |
| I5 | A consumer whose lease expired can neither ack nor nack | **Receipt fencing** on Ack/Nack/AckTx (`receipt=$r AND ready_at>now()`, row-locked) | Side effects outside Postgres — safe only via I2 (ClickHouse is downstream of Postgres, so N/A) |
| I6 | ClickHouse converges (with lag) to Postgres | **Full-row projection** from one snapshot with per-record monotonic `row_rev` into `ReplacingMergeTree(row_rev, is_deleted)`; insert-then-clear-dirty; **reconcile** + **rebuild** | Multiple writers per row; reading record and classification in separate snapshots |
| I7 | A classification is never attached to content it wasn't computed from | Classifier's guarded write `WHERE content_hash=$h AND taxonomy_version=$tv`; classification denormalised onto the record row | Timestamps |
| I8 | One tenant's burst cannot starve others | **realtime/bulk queue split** (apply stage) + **DRR over tenants in token units** (classifier, the scarce resource); work-conserving | Ingest rate limits alone |
| I9 | Attribute type drift never drops data | **Typed-suffix maps** (`attrs_s/n/b`), value stored under observed type; integers beyond ±2^53 stored as strings; mismatch vs registry counted | Rejecting to a DLQ; float64 for big IDs |
| I10 | Apply is effectively exactly-once inside Postgres | **AckTx**: apply + ack in one Postgres txn; a fenced-out receipt rolls back the apply | Not portable to SQS (ADR-007 trade-off) |

## 3. Scope

### MVP

**A. Ingest (`internal/ingest`)**
- **Slack Events API**: HMAC `v0` signature, 5-min replay window, `url_verification`, subtype
  **allowlist** (`""`, `thread_broadcast`, `file_share`, `message_changed`, `message_deleted`),
  bot messages ignored. Slack is **always admitted** (429 would lose data after Slack's retries);
  respond < 3 s.
- **CSV bulk import**: `imports(tenant, file_sha)` job table → re-upload returns the existing job;
  chunked txns (~1k rows) with group ids sorted inside each txn (deadlock-free); delivery key
  `(file_sha, row)`; version from `updated_at` column, else rejected unless `version_from=import`.
- **Generic JSON**: client `version` required; `Idempotency-Key` + stored body hash → 422 on mismatch.
  Full-snapshot semantics (patches unsupported, documented). Numbers via `json.Number`.
- Admission: token bucket per tenant for CSV/JSON (429 + `Retry-After`); global **load shed** (503)
  for CSV/JSON when the oldest realtime message is older than a threshold. Shed decisions are metrics.

**B. Queue (`internal/queue`) — SQS-FIFO-shaped, Postgres implementation**
- Queues: `realtime` (Slack, JSON) and `bulk` (CSV), separate worker pools.
- `Send` (in caller's txn): `INSERT INTO queue_groups … ON CONFLICT DO UPDATE SET pending=pending+1`
  **before** `INSERT INTO queue_messages` (row lock serialises id order within a group).
- `Receive`: CTE with `ORDER BY ready_at … FOR UPDATE SKIP LOCKED`, sets `receipt`, `ready_at=now()+vt`,
  `attempts=attempts+1`; if `attempts > maxAttempts` the head message is moved to `dead_letters`
  in the same txn and `attempts` reset. Then fetches up to `batch` messages per group ordered by id.
- `Ack` / `AckTx(tx)`: lock group row `WHERE receipt=$r AND ready_at>now() FOR UPDATE`; none → fenced
  error; `DELETE … RETURNING` → `pending -= n`, `attempts=0`, `ready_at=now()` (back of line);
  `pending=0` → delete group row in the same txn.
- `Nack(receipt, delay)`: fenced like Ack; `ready_at = now()+backoff(attempts)` with jitter.
  Workers ack the successful prefix of a batch first, then nack the failing message.
- Indexes: `queue_groups (queue, ready_at) WHERE pending>0`, `queue_messages (queue, group_id, id)`;
  `fillfactor=70` on `queue_groups`.

**C. Apply (`internal/pipeline`)**
- Per message, inside the AckTx txn:
  `INSERT … ON CONFLICT (tenant_id, record_id) DO UPDATE SET <all snapshot cols>, v_ts, v_tb
  WHERE (records.v_ts, records.v_tb) < (EXCLUDED.v_ts, EXCLUDED.v_tb)`; `created_at` is write-once.
  Return old/new state hash to decide side effects:
  - stale (guard failed) → nothing; noop (same state hash) → version only;
  - changed → `record_sync.row_rev++, dirty=true`; content changed → `classify_state='pending',
    claimed_until=NULL`; deleted → `classify_state='none'`.
- Attribute typing vs `attribute_registry` (I9) with `attr_type_conflicts_total{tenant,attr}`.

**D. Classifier (`internal/classify`)**
- One scheduler per deployment (Postgres advisory-lock leader) with a worker pool.
- Work derived from state: `record_sync.classify_state='pending'` (partial index
  `(tenant_id, pending_since)`), active tenants found by a loose index scan.
- **DRR** over tenants, deficit charged in **estimated tokens**; per-tenant in-flight cap;
  `fifo` baseline mode (global oldest-first, *no* per-tenant cap) for the experiment.
- Cache lookup **before** dispatch (hits cost no deficit). Cache key
  `(tenant, content_hash, taxonomy_version, model, prompt_version)`.
- Claim: `claimed_until = now()+ttl`; provider ctx timeout = ttl − margin.
- Done: one txn — insert `classifications` history row; update record classification columns and
  `record_sync (row_rev++, dirty, state='done')` **only** `WHERE content_hash=$h AND taxonomy_version=$tv`.
- Budget: `tenant_budget(spent, reserved, limit)`; reserve-then-settle
  (`UPDATE … SET reserved=reserved+$est WHERE spent+reserved+$est <= limit`); failure →
  `classify_state='skipped_budget'` (resumed when budget raised: `tributary budget set`).
- Providers: `claude` (Anthropic Go SDK, structured JSON output, cached system prompt with taxonomy),
  `baseline` (TF-IDF + nearest-centroid), `sim` (time-scaled: concurrency C, lognormal latency, TPM limit).

**E. Projection + analytics (`internal/project`, `internal/query`)**
- Projector: one-statement snapshot read of `records JOIN record_sync WHERE dirty LIMIT n` →
  batched ClickHouse insert → `UPDATE record_sync SET dirty=false WHERE (tenant,record,row_rev) IN (…)`.
  Insert-before-clear: crash ⇒ re-insert of the same `row_rev` (RMT dedups). No locks held across the
  CH call ⇒ CH outage delays freshness only.
- ClickHouse `feedback`: `ReplacingMergeTree(row_rev, is_deleted)`,
  `ORDER BY (tenant_id, toDate(created_at), record_id)`, `created_at DateTime64(6,'UTC')`.
- Query API: volume by category over time, sentiment trend, rising categories (period-over-period),
  attribute filters. Uses `FINAL` (ADR-006 on `FINAL` vs `argMax`).
- `reconcile`: per `(tenant, bucket = first hex char of record_id)` compare `count` and `sum(row_rev)`
  of live rows, drill down on mismatch; also queue `pending == count(messages)` per group.
- `rebuild`: mark all `dirty` (or one tenant).

**F. Contracts** — `proto/tributary/v1/feedback_event.proto` with evolution policy + compatibility test.

**G. Ops & observability**
- Embedded SQL migrations (`schema_migrations`), expand/contract policy documented.
- pgxpool sizing, `statement_timeout`, graceful drain on SIGTERM (stop receiving, finish in-flight, ack).
- Metrics: ingest by source/outcome, dedup hits, shed/429 counts, queue depth + oldest age per queue,
  DLQ depth/age per tenant, apply outcomes (applied/stale/noop/tombstone/fenced), projector lag,
  **end-to-end freshness** (ingest→ClickHouse), classifier wait (pending→claimed) and
  ingest→classified per tenant, LLM tokens/$ per tenant, type conflicts.
- CLI: `dlq ls|replay`, `reconcile`, `rebuild`, `reclassify --dry-run`, `budget set`.

**H. Evidence**
- Tests listed in §7. Fairness experiment §8. Eval §9. One throughput curve (apply msgs/s vs workers).
- `docs/RESULTS.md` with hardware stated and raw numbers.

### Stretch
1. Postgres full-text + semantic search (pgvector) with RRF.
2. Claude Message Batches for backfills + cost comparison.
3. SQS adapter + `aws-lambda-go` handlers + SAM template ("validated, not deployed").
4. Postgres RLS.

### Cut
RAG `/ask`, Zendesk, taxonomy suggestion, UI, Kubernetes, OAuth installs, multiple binaries,
`admission-only` fairness mode, extra throughput curves.

## 4. Architecture

```
Slack (always admitted) ─┐
JSON / CSV (bucket+shed) ┴► ingest ──txn──► inbox + queue_groups/queue_messages
                                              realtime │        │ bulk
                                                       ▼        ▼
                                       apply workers (AckTx: guarded upsert + ack, one txn)
                                                       │
                                  records (snapshot cols, classification cols)
                                  record_sync (row_rev, dirty, classify_state, claimed_until)
                                       │ dirty                        │ pending
                                       ▼                              ▼
                       projector (snapshot→CH→clear)        classifier leader: cache → DRR(tokens)
                                       │                     → claude | baseline | sim → guarded write
                                       ▼
                         ClickHouse feedback (RMT row_rev,is_deleted) → query API, reconcile
```

## 5. Version spec per source

Version = `(v_ts µs, v_tb)`, compared lexicographically. Every event is a **full snapshot**.

| Source | Object key | `v_ts` | `v_tb` | Delete | Delivery key |
|---|---|---|---|---|---|
| Slack new msg | `channel:event.ts` | `event.ts` | fnv(event_id) | — | `event_id` |
| Slack `message_changed` | `channel:event.message.ts` | outer `event.ts` (`message.edited.ts` is absent on unfurls/thread-parent updates) | fnv(event_id) | — | `event_id` |
| Slack `message_deleted` | `channel:event.deleted_ts` | outer `event.ts` | fnv(event_id) | tombstone | `event_id` |
| CSV row | `external_id` | `updated_at` column (or import time with `version_from=import`, documented hazard) | fnv(row content) | `deleted=true` | `(file_sha, row)` |
| JSON | `external_id` | client `version` | 0 | `deleted:true` | `Idempotency-Key` (+ body hash) |

Slack `ts` strings are parsed as two integers (float64 can't hold 16 digits exactly).

## 6. Data model

Postgres: `tenants`, `attribute_registry`, `taxonomies`, `tenant_budget`, `inbox`, `imports`,
`idempotency_keys`, `queue_groups`, `queue_messages`, `dead_letters`, `records`, `record_sync`,
`classifications`, `classify_cache`, `llm_ledger`, `schema_migrations`.
ClickHouse: `feedback` (above). Full DDL lives in `migrations/`.

## 7. Tests

- Unit: Slack signature/replay/parse (incl. edits without `edited`, deletes, threads, bots), version
  extraction, `slackTS`, json.Number attrs, token bucket, DRR (token-weighted shares), TF-IDF, metrics.
- **Property test** (seeded, N objects × random histories incl. edits/deletes/late creates/duplicate
  deliveries/shuffles, multiple concurrent workers) → PG == max-version model; no resurrection;
  CH FINAL == PG after projection; classification hash == content hash for live records.
- **No-op regression test** for the v1→v3→late-v2 sequence.
- **Fencing**: lease expiry → zombie Ack/Nack/AckTx rejected, apply rolled back, no loss.
- **Offset-gap**: concurrent enqueues committing out of order → nothing lost.
- **Poison**: message that panics the worker → DLQ after N receives, group continues.
- **Crash**: kill between CH insert and dirty-clear → reconcile clean.
- Protobuf compatibility test. Integration tests auto-skip without local PG/CH.

## 8. Fairness experiment

Open-loop Poisson load; tenant A at 100× rate, B–J light; offered load > `sim` capacity; warm-up
excluded; ≥10k B–J samples; time-scaled sim. Modes `fifo` vs `drr`. Report B–J pending→claimed and
ingest→classified p50/p99 (median + min–max of 5 runs) and A's throughput (work conservation).

## 9. Eval

Harness on any `text,label` CSV with seeded split. Dataset: Banking77 (CC-BY-4.0) fetched by script,
not vendored; synthetic set for smoke tests only. `baseline` vs `claude` (zero-shot vs supervised,
stated): macro-F1, per-class F1, **paired bootstrap CI on the difference**, $/1k items, p50 latency.
Sentiment not evaluated (no labels) — stated.

## 10. ADRs
001 per-message ack vs offsets · 002 message groups vs hash-mod-P · 003 ClickHouse as derived view ·
004 classification work from state · 005 typed-suffix attrs · 006 FINAL vs argMax ·
007 AckTx (apply+ack in one txn) vs SQS portability · 008 AWS mapping + cost model.

---

## Changelog v1 → v2 (review round 1)
Offset-gap loss → per-message ack · DRR only in classifier, message groups · invariant table ·
CH two-writer clobber → full-row projection · per-source version spec, tombstones · no hash-mod-P ·
typed-suffix instead of DLQ · cut RAG/Zendesk/4 processes · classification from state ·
reconcile/rebuild · simulated LLM for fairness · public eval dataset.

## Changelog v2 → v3 (review round 2)
- **No-op skip broke I2** → version always written; no-op suppresses side effects only.
- **Slack 429 = data loss** → Slack always admitted; bucket + shed only for CSV/JSON.
- **Projector locks stalled ingest** → snapshot read, CH insert, then guarded clear; no locks across CH.
- **Two-snapshot projection** → classification denormalised onto `records`; one-statement read.
- **Poison messages / unfenced Nack** → DLQ in Receive txn by attempts; Nack fenced; ack prefix first.
- **Slack version rules** → outer `event.ts`, exact object keys, subtype allowlist, integer ts parse.
- **Attr patches** → full-snapshot replace of all three maps.
- Queue SQL pinned (receive CTE, ack shape, group-before-message, sorted locks, indexes, fillfactor).
- realtime/bulk split (I8 end-to-end) · narrow `record_sync` for hot flags · classifier claim/timeout
  rules · reserve-then-settle budget · DRR in token units, single leader · `created_at` write-once,
  `DateTime64(6,'UTC')` · reconcile by `count+sum(row_rev)` buckets · CSV `imports` + JSON idempotency
  body hash · `json.Number` · AckTx (I10) · migrations, drain, DLQ gauges · experiment rigour
  (fifo w/o cap, open-loop, warm-up, paired bootstrap) · FTS → stretch.

## Changelog: implementation review (after build)

An independent reviewer read the finished code against the invariants and reported 12 defects.
All 12 were fixed, and each has a regression test where one is practical:

| # | Defect | Fix |
|---|---|---|
| 1 | An item the model skipped was retried forever (paid calls, no attempt count) | "No answer" counts an attempt → `failed` after MaxAttempts (`TestUnansweredItemFailsAfterMaxAttempts`). Stale answers still retry for free |
| 2 | A batch outliving its lease rolled back its healthy prefix; repeated, that could dead-letter healthy messages | Per-lease deadline; prefix acked before the deadline; untouched leases `Release`d without penalty; failed groups retried **head-only** (`TestRetryIsHeadOnly`); NackAll on a fresh context |
| 3 | A recovered panic left the savepoint open, so a half-applied message committed | Savepoint rolled back in the recover path |
| 4 | A multi-month CSV backfill could exceed ClickHouse's partitions-per-insert limit and stall projection for everyone | `max_partitions_per_insert_block=0` on projector inserts; `created_at` range-checked at ingest |
| 5 | CSV `updated_at` in epoch **milliseconds** became year ~56,000 and froze the record | Unit detected by magnitude; implausible times rejected (`TestParseTimeUnitsAndRange`) |
| 6 | Billed-but-unusable responses (refusal, truncation) were never charged to the budget | Provider returns usage with the error; scheduler settles and ledgers actual spend |
| 7 | A taxonomy change racing a classifier write could leave a record classified under the old taxonomy | Write takes `FOR SHARE` on the tenant row; `SetTaxonomy` updates it first, so they serialise |
| 8 | A leader whose session (and advisory lock) died kept leading | Leader watchdog checks `pg_locks` on the lock's own connection, cancels on loss, discards the suspect connection |
| 9 | One poisoned group could trigger load shedding for every tenant | Shed signal ignores groups in retry |
| 10 | Reconcile ignored `rows.Err()` (timeouts produced false divergences) | Checked after every scan |
| 11 | Duplicate result ids double-wrote a record | Deduplicated in the provider and in the write |
| 12 | Resumed CSV imports double-counted duplicates | Duplicates derived from cumulative counters |

Also found while running the experiments: the DRR in-flight cap was **not work-conserving**: a
lone busy tenant could never use more than `cap` workers. The cap is now soft: it orders tenants,
but it never idles a free worker (`TestDRRSoloTenantUsesAllWorkers`). The zero-shot baseline
returned an arbitrary argmax for texts with no vocabulary overlap; it now answers
`uncategorized` explicitly, with light stemming added.
