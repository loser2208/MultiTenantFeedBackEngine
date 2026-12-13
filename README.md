# Tributary

**Authors:** Ayush Sheta · [github.com/Ayushsheta2005](https://github.com/Ayushsheta2005) and Shivam Gupta · [github.com/loser2208](https://github.com/loser2208)

**A multi-tenant customer-feedback ingestion and LLM-classification engine in Go.**
Slack, JSON and CSV feedback flows through an idempotent, version-ordered pipeline into Postgres,
gets classified into each tenant's taxonomy by Claude under a fairness scheduler and a budget, and is
projected into ClickHouse for analytics.

Every mechanism exists to protect a named invariant, and every invariant has a test or a
benchmark that fails when it is broken.

```
Slack (signed, always admitted) ─┐
JSON / CSV (token bucket + shed) ┴► ingest ──one txn──► inbox (dedup) + message-group queue
                                                          realtime │          │ bulk
                                                                   ▼          ▼
                                            apply workers — version-guarded upsert + ack in ONE txn
                                                                   │
                                     records (source of truth)  ·  record_sync (row_rev, dirty, classify_state)
                                              │ dirty                              │ pending
                                              ▼                                    ▼
                          projector: snapshot → ClickHouse → clear     classifier leader: cache → single-flight
                                              │                          → DRR over tenants (token units)
                                              ▼                          → Claude / baseline / sim → guarded write
                      ClickHouse ReplacingMergeTree(row_rev, is_deleted) → analytics API · reconcile · rebuild
```

## What it guarantees

| # | Invariant | Mechanism | Proven by |
|---|---|---|---|
| I1 | A retried delivery has no extra effect | `inbox` dedup insert + enqueue in one txn (transactional outbox) | ingest tests, demo duplicate |
| I2 | Records converge to the max-version state under any order, duplicates or retries | Version guard on `(v_ts, v_tb)`, full-snapshot events. A no-op still advances the version | `TestConvergence` (property test), no-op regression test, mutation check |
| I3 | Deletes are never resurrected by late writes | Versioned tombstones | apply tests |
| I4 | No enqueued message is lost | Per-message ack, never offsets ([ADR-001](docs/adr/001-per-message-ack.md)) | `TestOutOfOrderCommitNotLost` |
| I5 | An expired consumer can't ack or nack | Receipt fencing, row-locked | `TestFencing` (zombie's apply rolled back) |
| I6 | ClickHouse converges to Postgres | Full-row projection with `row_rev`, insert-then-clear, reconcile/rebuild ([ADR-003](docs/adr/003-clickhouse-derived-view.md)) | `TestConvergence` with an injected projector crash |
| I7 | A classification never attaches to content it wasn't computed from | Write guarded by content hash and taxonomy version ([ADR-004](docs/adr/004-classification-from-state.md)) | `TestStaleResultDiscarded` |
| I8 | One tenant's burst can't starve others | realtime/bulk split + work-conserving **DRR in token units** with a soft in-flight cap | `fairness` experiment, DRR unit tests |
| I9 | Attribute type drift never drops data | Typed-suffix maps `attrs_s/n/b`; ints beyond ±2^53 kept as strings ([ADR-005](docs/adr/005-typed-suffix-attrs.md)) | apply + model tests |
| I10 | Apply is effectively exactly-once inside Postgres | AckTx: apply and ack in one txn ([ADR-007](docs/adr/007-acktx-vs-sqs.md)) | `TestFencing`, `TestConvergence` |

## Results

Apple M5 laptop with local Postgres 17 and ClickHouse 26.11. Full method and raw data are in
[docs/RESULTS.md](docs/RESULTS.md).

| | |
|---|---|
| **Noisy neighbour** (heavy tenant at 100× the rate of 9 light tenants, 1.25× overload, 5 runs per mode, 10,373 light-tenant samples each) | Light-tenant p99 classification wait: **114.5 s with FIFO → 0.25 s with DRR (466× lower)**, at a **5.4% throughput cost**. The cost was traced to smaller batches |
| **Apply throughput** (dedup → lease → version-guarded upsert → ack in one txn; convergence verified on every run) | **3.8K msgs/s** with 1 worker → **20.1K msgs/s** with 16 |
| **Correctness** | A seeded property test (random edit/delete histories, duplicate and re-keyed redeliveries, a crashing consumer, an injected projector crash) requires Postgres **and** ClickHouse to equal a reference model. Disabling the version guard makes it fail. All suites pass under `-race` |
| **Demo** (real HTTP) | 599 Slack/JSON/CSV records classified and projected in ~2 s; reconcile `divergent=0` |
| **Code review** | An independent review found 12 defects (e.g. an LLM retry loop that could bill forever, healthy messages dead-lettered after lease expiry). All fixed with regression tests ([PLAN.md changelog](docs/PLAN.md)) |

## Quickstart (macOS, no Docker)

```bash
brew install go postgresql@17 protobuf && brew install --cask clickhouse
make up          # local Postgres :55432 and ClickHouse :59000, data under .local/
make test        # unit + integration tests (needs `make up`)
make serve       # all roles in one process on 127.0.0.1:8080 (classifier: offline baseline)
make demo        # in another shell: tenant, taxonomy, Slack/JSON/CSV traffic, analytics read-back
./bin/tributary reconcile   # Postgres vs ClickHouse: expect OK
```

To classify with Claude instead of the offline baseline:

```bash
ant auth login        # or: export ANTHROPIC_API_KEY=...
TRIBUTARY_CLASSIFIER=claude TRIBUTARY_CLAUDE_MODEL=claude-haiku-5-5 ./bin/tributary serve
```

The default Claude model is `claude-opus-5-5`; `claude-haiku-5-5` is ~40× cheaper per item. Calls
use structured outputs (the category is a schema enum), a cached per-tenant taxonomy prompt, and
server-side refusal fallbacks. Set a budget first: `tributary tenant budget --id acme --usd 5`.

## API

All tenant routes are under `/v1/tenants/{tenant}`. Everything except Slack uses `Authorization: Bearer <key>`.

| Method | Path | Notes |
|---|---|---|
| POST | `/slack/events` | Slack Events API. Signature-verified (v0 HMAC, 5-min window). Handles new / edited / deleted messages and threads. Always admitted; never 429 (Slack would drop data) |
| POST | `/feedback` | JSON `{external_id, version, text, author?, created_at?, deleted?, attrs?}`. `Idempotency-Key` supported; reuse with a different body → 422. 202 new / 200 duplicate |
| POST | `/imports?filename=&version_from=` | CSV body: `external_id,text[,updated_at][,deleted][,any typed attrs…]`. Resumable job, re-upload is idempotent |
| GET | `/imports/{id}` | Import job status |
| GET | `/records/{id}` | Current record from Postgres (source of truth) |
| GET | `/feedback?limit=&from=&to=&category=&…` | Latest feedback from ClickHouse |
| GET | `/analytics/volume?interval=hour\|day\|week\|month` | Volume by category over time |
| GET | `/analytics/sentiment?interval=…` | Sentiment mix and net sentiment |
| GET | `/analytics/rising?window=24h` | Categories growing fastest vs the previous window |
| GET | `/usage` | LLM spend, budget, per-day tokens |

Filters on the read endpoints: `attr.plan=enterprise`, `num.mrr.gte=500`, `bool.churn_risk=true`.
Ops endpoints: `/metrics` (Prometheus), `/healthz`, `/readyz`.

## CLI

```
tributary serve [--roles api,apply,project,classify,janitor]   # one binary, any subset of roles
tributary tenant create|taxonomy|attr|budget …
tributary reconcile | rebuild | reclassify --dry-run | dlq ls | dlq replay
tributary demo | eval | fairness | bench-apply                  # evidence
```

Roles coordinate with Postgres advisory locks: run any number of `serve` processes, and the
projector, classifier and janitor each have exactly one active leader.

## Configuration

`TRIBUTARY_PG_DSN`, `TRIBUTARY_CH_DSN` (empty disables analytics), `TRIBUTARY_HTTP_ADDR`,
`TRIBUTARY_APPLY_WORKERS_REALTIME` / `_BULK`, `TRIBUTARY_VISIBILITY_TIMEOUT`, `TRIBUTARY_MAX_ATTEMPTS`,
`TRIBUTARY_SHED_OLDEST_AGE`, `TRIBUTARY_CLASSIFIER` (`baseline` | `claude` | `sim` | `none`),
`TRIBUTARY_CLASSIFIER_MODE` (`drr` | `fifo`), `TRIBUTARY_CLASSIFIER_WORKERS`,
`TRIBUTARY_CLAUDE_MODEL`, `TRIBUTARY_CLAUDE_EFFORT`.

## Evaluation

`tributary eval` scores any `text,label` CSV: accuracy, macro-F1 with a bootstrap CI, per-class F1,
top confusions, $/1k items and latency. With two providers it adds a **paired bootstrap CI on the
macro-F1 difference**. `scripts/fetch_banking77.sh` downloads Banking77 (CC-BY-4.0, 77 intents).
The dataset is not vendored. The offline baseline scores **0.795 accuracy / 0.796 macro-F1** on
the full official test set (3,080 items); see [docs/RESULTS.md](docs/RESULTS.md#5-classification-quality). See [docs/EVAL.md](docs/EVAL.md) for methodology and caveats.

## Layout

```
cmd/tributary         single binary: serve, ops, evidence commands
internal/ingest       Slack/JSON/CSV parsing, signature check, admission, inbox + enqueue
internal/queue        Postgres message-group queue: leases, fencing, backoff, DLQ
internal/pipeline     version-guarded apply, AckTx workers
internal/project      ClickHouse projector, reconcile, rebuild
internal/classify     scheduler (DRR / FIFO), single-flight, cache, budget; Claude, baseline, sim providers
internal/query        read + analytics API
internal/eval         metrics, bootstrap CIs, eval harness
internal/loadgen      demo client, fairness experiment, apply benchmark
internal/e2e          convergence property test
docs/                 PLAN (invariants, scope, review changelogs), ADRs, RESULTS, EVAL
```

## Known limitations

- **Single Postgres.** Queue, records and sync state share one database. That is what makes
  AckTx possible, but it caps throughput at one primary. ADR-008 maps the design onto SQS/DynamoDB.
- **Single classifier leader.** Dispatch is cheap compared with LLM latency. A tenant-hash-sharded
  leader is the next step if it ever isn't.
- **Fairness costs batching.** Light tenants are served promptly in small batches, and each call
  pays fixed latency (measured in RESULTS.md). A short linger window or cross-tenant batching for
  shared taxonomies would recover throughput.
- **Projector batches retry as a unit.** Inputs are validated at ingest, but a row ClickHouse
  rejects for another reason would block its batch. The next step is bisecting the batch to
  quarantine bad rows.
- **Baseline classifier is lexical.** Zero-shot TF-IDF on category descriptions is a floor, not a
  product. Claude is the real classifier, and `eval` measures the gap.

## Design notes

- [PLAN.md](docs/PLAN.md): scope and invariants, revised through two review rounds (changelogs included).
- ADRs: [001 per-message ack](docs/adr/001-per-message-ack.md) · [002 message groups](docs/adr/002-message-groups.md) ·
  [003 ClickHouse as derived view](docs/adr/003-clickhouse-derived-view.md) · [004 classification from state](docs/adr/004-classification-from-state.md) ·
  [005 typed-suffix attrs](docs/adr/005-typed-suffix-attrs.md) · [006 FINAL vs argMax](docs/adr/006-final-vs-argmax.md) ·
  [007 AckTx vs SQS](docs/adr/007-acktx-vs-sqs.md) · [008 AWS mapping + cost](docs/adr/008-aws-mapping-and-cost.md)
