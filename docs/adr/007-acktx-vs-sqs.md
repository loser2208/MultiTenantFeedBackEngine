# ADR-007: AckTx (apply and ack in one transaction), and what changes on SQS

**Status:** accepted

## Context
At-least-once delivery plus an idempotent apply gives effectively-once *state*. But "apply then
ack" in two steps leaves a window: if the lease expires between them, another consumer re-applies.
That is harmless thanks to the version guard, but it costs duplicate side effects such as
`row_rev` bumps and projection work.

## Decision
Because the queue lives in the same Postgres as the records, a worker applies a group's messages
*and* settles the lease (ack the applied prefix, nack the first failure) in **one transaction**,
fenced on the lease receipt (`receipt = $r AND ready_at > now()`, row-locked). A zombie consumer
whose lease expired fails the fence, and its whole transaction, apply included, rolls back
(I5, I10). `TestFencing` proves the zombie's side effect never becomes visible.

## Consequences
+ Exactly-once *effects* inside Postgres, not just exactly-once state.
− Not portable. On SQS the ack is a separate network call, so the design degrades to
  at-least-once apply. It stays correct because of the version guard (I2) and inbox dedup (I1),
  which are tested independently of AckTx (`TestConvergence` runs with a crashing consumer).
  The guarantees are layered on purpose: AckTx is an optimisation on top of idempotence, not a
  replacement for it.
