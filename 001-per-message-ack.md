# ADR-001: Per-message acknowledgement, not offset commits

**Status:** accepted

## Context
The apply stage consumes a queue concurrently. Kafka-style consumers commit an *offset*: "everything
up to N is done". With concurrent producers on Postgres, ids are assigned at insert but become visible
at commit, so id 105 can be visible before id 104. A consumer that saw 105 and committed offset 105
would silently skip 104 once it commits. This is the classic *offset-gap* data-loss bug, and it is
easy to miss in tests because it only appears under concurrent producers.

## Decision
Each message is acknowledged individually: `DELETE FROM queue_messages WHERE id = ANY($acked)`
under a valid lease. A group's `pending` counter is decremented by the number of rows **actually
deleted**, never by the number we *meant* to delete.

## Consequences
+ No commit order can lose a message (invariant I4). `TestOutOfOrderCommitNotLost` holds a
  transaction open to force the gap, and it passes.
+ It maps 1:1 to SQS `DeleteMessageBatch`.
− One delete per message instead of one offset write per partition. At our volumes Postgres
  handles this easily (see `bench-apply`). The cost is write amplification, not correctness.
