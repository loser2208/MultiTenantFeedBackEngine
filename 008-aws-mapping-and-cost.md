# ADR-008: Mapping to AWS, and the cost model

**Status:** accepted (design only: nothing here is deployed)

## Mapping

| Tributary (local) | AWS (Enterpret-style) | Notes |
|---|---|---|
| `inbox` + transactional enqueue | API Gateway → Lambda → DynamoDB conditional put (dedup) + SQS FIFO | Dedup key = delivery id. DynamoDB TTL replaces the inbox sweep |
| `queue_groups` / `queue_messages` | SQS FIFO, `MessageGroupId = tenant:record` | Per-message delete = ADR-001. Visibility timeout = lease. DLQ via redrive policy |
| apply workers (AckTx) | Lambda SQS event source (batch, partial batch response) | AckTx is not possible here (ADR-007). Correctness rests on the version guard |
| `records` (Postgres) | Aurora Postgres, or DynamoDB with a conditional write on version | The guard is `ConditionExpression: v < :v` |
| projector → ClickHouse | DynamoDB/Aurora CDC (Streams / DMS) → Lambda → ClickHouse Cloud | `row_rev` ordering is unchanged |
| classifier leader | ECS service with one leader (DynamoDB lease), workers calling the Claude API | Fixed concurrency is a natural fit for DRR |
| Prometheus metrics | CloudWatch EMF or Amazon Managed Prometheus | Same metric names |

## Cost model (per 1M feedback items; estimates, verify current list prices)

The **LLM dominates**, so the levers are tokens and model choice, not infrastructure:

- Per item: ~50 input tokens (text plus JSON framing) and ~20–25 output tokens (structured JSON).
  The taxonomy prompt is a cached prefix, billed at the cache-read rate after the first call in
  each 5-minute window.
- With the price table in `internal/classify/claude.go`:
  - `claude-opus-5-5` ($4 in / $20 out per MTok): ≈ 1M × (50×4 + 22×20)/1e6 ≈ **$640 per 1M items**.
  - `claude-haiku-5-5` ($0.10 / $0.50): ≈ **$16 per 1M items**.
  - The `eval` command measures the real figure ($/1k items) from API usage. Trust that over this
    arithmetic.
- The pipeline cuts LLM calls before they happen: content-hash cache, single-flight coalescing of
  identical texts, no re-classification on attribute-only or no-op updates, and a per-tenant
  monthly budget with reserve-then-settle accounting (items are `skipped_budget`, not dropped).
- Infrastructure for 1M items/month (SQS FIFO requests, Lambda ms, Aurora, ClickHouse storage)
  is in the tens of dollars. It is dwarfed by even the Haiku LLM line.

`tributary reclassify --tenant T --dry-run` prices a taxonomy change before anyone commits to it.
