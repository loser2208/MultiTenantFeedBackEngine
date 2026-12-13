# ADR-006: Query ReplacingMergeTree with FINAL, not argMax

**Status:** accepted

## Context
ReplacingMergeTree dedups only at merge time, so queries must deduplicate themselves. The two
standard options are `SELECT … FROM feedback FINAL` and
`argMax(col, row_rev) … GROUP BY record_id`.

## Decision
`FINAL`. The sorting key is `(tenant_id, toDate(created_at), record_id)` and partitions are
monthly. Every query filters on tenant and time, so FINAL only merges the few parts it reads.
Since ClickHouse 23.x, FINAL is parallelised and skips merging for parts with no overlap.
argMax would also need `is_deleted` handling in every aggregate and is easy to get subtly wrong.

## Consequences
+ Query SQL stays readable, and deletes are handled by `is_deleted` in the engine.
− FINAL costs more on wide unfiltered scans. If profiling showed that, the fix is a
  pre-aggregated materialised view per (tenant, day, category), not argMax everywhere.
