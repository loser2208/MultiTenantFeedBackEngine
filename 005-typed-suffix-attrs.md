# ADR-005: Typed-suffix attribute maps

**Status:** accepted

## Context
Customers attach arbitrary metadata (plan, MRR, churn_risk, region). Types drift: `seats` is
`"12"` in one CSV and `12` in another JSON event. Rejecting mismatches loses data. Coercing
silently corrupts it. Storing everything as strings breaks numeric filters.

## Decision
Mirror KOSH's `__s/__n/__b` columns. Each value is stored under its **observed** type in
`attrs_s Map(String,String)`, `attrs_n Map(String,Float64)` or `attrs_b Map(String,Bool)`.
A per-tenant `attribute_registry` declares the expected type. A mismatch is *stored anyway* and
counted (`tributary_attr_type_conflicts_total`). Integers outside ±2^53 are stored as strings,
because float64 would silently round a 19-digit account ID. CSV cells are inferred canonically.

## Consequences
+ No data loss on type drift (I9). Numeric and boolean filters work natively in ClickHouse:
  `num.mrr.gte=500`, `bool.churn_risk=true`.
+ A key can exist under two types. Queries name the type explicitly, which is honest about it.
− Three maps instead of one. ClickHouse Map lookups scan the map per row; hot attributes would be
  promoted to real columns, which is what a registry makes possible.
