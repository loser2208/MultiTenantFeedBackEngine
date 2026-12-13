# ADR-003: ClickHouse is a derived view; Postgres is the source of truth

**Status:** accepted

## Context
Analytics (volume by category over time, sentiment by attribute) need a columnar store. But
ClickHouse has no transactions across tables, no row-level version guard, and merges asynchronously.
Applying events straight into it would make convergence depend on arrival order.

## Decision
Every write lands in Postgres first, under the version guard. A per-record monotonic `row_rev` is
bumped on every change, and `record_sync.dirty` marks the row. A single projector (advisory-lock
leader):
1. reads dirty rows **in one statement** (one snapshot: record and classification together),
2. inserts full rows into `ReplacingMergeTree(row_rev, is_deleted)`,
3. **then** clears `dirty WHERE row_rev = <seen>`. A row that changed in the meantime stays dirty.

Insert-then-clear means a crash between the two steps causes a duplicate insert, which
ReplacingMergeTree collapses. It never causes a loss.

## Consequences
+ ClickHouse converges to Postgres (I6). `TestConvergence` kills the projector between insert and
  clear and then requires `reconcile` to be clean and CH FINAL to equal the model.
+ `reconcile` compares per-(tenant, bucket) count and sum(row_rev) and drills into mismatches.
  `rebuild` re-marks everything dirty. The view is disposable.
− Analytics lag Postgres by roughly one projector interval (exported as a freshness metric).
− Postgres carries the write load. At Enterpret's scale it would be the event log (Kafka/SQS) that
  feeds a sharded store, but the invariants and their tests stay the same.
