-- ClickHouse is a DERIVED VIEW of Postgres (ADR-003): it can always be rebuilt.
-- One row per record version; ReplacingMergeTree keeps the max row_rev per sort key and drops
-- rows whose winning version has is_deleted = 1 (on merge, and at query time with FINAL).
-- created_at is immutable per record (write-once in Postgres), which is what makes it safe to
-- put in the sort key and partition key: every version of a record lands in the same part range.
CREATE TABLE IF NOT EXISTS feedback
(
    tenant_id        LowCardinality(String),
    record_id        String,
    created_at       DateTime64(6, 'UTC'),
    source           LowCardinality(String),
    external_id      String,
    text             String,
    author           String,
    category         LowCardinality(String),
    sentiment        LowCardinality(String),
    confidence       Float32,
    taxonomy_version UInt32,
    -- KOSH-style typed attributes: a value lives under the map of its observed type.
    attrs_s          Map(String, String),
    attrs_n          Map(String, Float64),
    attrs_b          Map(String, UInt8),
    ingested_at      DateTime64(6, 'UTC'),
    projected_at     DateTime64(6, 'UTC'),
    row_rev          UInt64,
    is_deleted       UInt8
)
ENGINE = ReplacingMergeTree(row_rev, is_deleted)
PARTITION BY toYYYYMM(created_at)
ORDER BY (tenant_id, toDate(created_at), record_id);
