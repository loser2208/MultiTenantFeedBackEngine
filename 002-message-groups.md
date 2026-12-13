# ADR-002: Message groups per (tenant, record), not hash-mod-P partitions

**Status:** accepted

## Context
Updates to the same record must apply in order; different records should proceed in parallel.
Kafka-style systems hash the key into P partitions, with one consumer per partition. That forces
head-of-line blocking: one slow or poisoned record stalls every other record that hashed to the
same partition, and parallelism is capped at P.

## Decision
SQS-FIFO-style **message groups**: `group_id = tenant:record_id`. `queue_groups` holds one row per
group: pending count, lease receipt, `ready_at` (lease expiry or backoff), attempts. `Receive`
leases whole groups with `FOR UPDATE SKIP LOCKED`, so a group is processed by at most one consumer
at a time while thousands of groups run in parallel. The group row is upserted *before* the message
insert, and batches are sorted by group, so two producers can't deadlock.

## Consequences
+ Per-record ordering with parallelism bounded by the number of active records, not by P.
+ A poison message backs off and dead-letters **its own group only** (`TestPoisonToDLQ`).
+ It maps directly onto SQS FIFO `MessageGroupId`.
− Ordering is *ingest commit order*, not source order. That is why the version guard (I2) exists:
  queue order is a performance property, never a correctness one.
