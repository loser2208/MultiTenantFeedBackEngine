-- Tributary schema v1.
-- Policy: migrations are append-only and expand/contract — add nullable columns or new
-- tables first, deploy code that writes both, backfill, then drop the old shape in a later
-- migration. Never rename in place.

CREATE EXTENSION IF NOT EXISTS pgcrypto; -- gen_random_uuid() for receipts

-- ---------------------------------------------------------------- tenants & config
CREATE TABLE tenants (
    id                   text PRIMARY KEY,
    name                 text NOT NULL,
    api_key_hash         text NOT NULL,              -- sha256 hex of the bearer key
    slack_signing_secret text NOT NULL DEFAULT '',
    ingest_rps           double precision NOT NULL DEFAULT 200,   -- CSV/JSON token bucket
    ingest_burst         integer NOT NULL DEFAULT 1000,
    taxonomy_version     integer NOT NULL DEFAULT 0,
    created_at           timestamptz NOT NULL DEFAULT now()
);

-- categories: [{"name": "billing", "description": "..."}]
CREATE TABLE taxonomies (
    tenant_id  text NOT NULL REFERENCES tenants(id),
    version    integer NOT NULL,
    categories jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, version)
);

CREATE TABLE attribute_registry (
    tenant_id     text NOT NULL REFERENCES tenants(id),
    name          text NOT NULL,
    declared_type text NOT NULL CHECK (declared_type IN ('string', 'number', 'bool')),
    PRIMARY KEY (tenant_id, name)
);

-- Reserve-then-settle LLM budget (monthly).
CREATE TABLE tenant_budget (
    tenant_id    text PRIMARY KEY REFERENCES tenants(id),
    month        date NOT NULL,
    limit_usd    numeric(14, 6) NOT NULL,
    spent_usd    numeric(14, 6) NOT NULL DEFAULT 0,
    reserved_usd numeric(14, 6) NOT NULL DEFAULT 0
);

-- ---------------------------------------------------------------- ingest
-- Delivery dedup (I1). body_hash lets the JSON API return 422 when an Idempotency-Key
-- is reused with a different body.
CREATE TABLE inbox (
    tenant_id   text NOT NULL,
    source      text NOT NULL,
    delivery_id text NOT NULL,
    body_hash   text NOT NULL DEFAULT '',
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, source, delivery_id)
);
CREATE INDEX inbox_received_at ON inbox (received_at); -- TTL janitor

CREATE TABLE imports (
    id             bigserial PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id),
    file_sha       text NOT NULL,
    filename       text NOT NULL DEFAULT '',
    version_from   text NOT NULL,
    status         text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'done', 'failed')),
    rows_total     integer NOT NULL DEFAULT 0,
    rows_enqueued  integer NOT NULL DEFAULT 0,
    rows_duplicate integer NOT NULL DEFAULT 0,
    rows_rejected  integer NOT NULL DEFAULT 0,
    first_error    text NOT NULL DEFAULT '',
    created_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    UNIQUE (tenant_id, file_sha)
);

-- ---------------------------------------------------------------- queue (SQS-FIFO shaped)
-- A group is leased as a unit. ready_at doubles as the lease expiry while a receipt is out:
-- a lease is live iff receipt IS NOT NULL AND ready_at > now().
CREATE TABLE queue_groups (
    queue      text NOT NULL,
    group_id   text NOT NULL,
    tenant_id  text NOT NULL,
    pending    integer NOT NULL,
    ready_at   timestamptz NOT NULL DEFAULT now(),
    receipt    uuid,
    attempts   integer NOT NULL DEFAULT 0,  -- consecutive receives of the current head without an ack
    last_error text NOT NULL DEFAULT '',
    PRIMARY KEY (queue, group_id)
) WITH (fillfactor = 70);
CREATE INDEX queue_groups_ready ON queue_groups (queue, ready_at) WHERE pending > 0;

CREATE TABLE queue_messages (
    id          bigserial PRIMARY KEY,
    queue       text NOT NULL,
    group_id    text NOT NULL,
    tenant_id   text NOT NULL,
    body        bytea NOT NULL,
    enqueued_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX queue_messages_group ON queue_messages (queue, group_id, id);
CREATE INDEX queue_messages_oldest ON queue_messages (queue, id);

CREATE TABLE dead_letters (
    id          bigserial PRIMARY KEY,
    queue       text NOT NULL,
    group_id    text NOT NULL,
    tenant_id   text NOT NULL,
    message_id  bigint NOT NULL,
    body        bytea NOT NULL,
    error       text NOT NULL,
    attempts    integer NOT NULL,
    enqueued_at timestamptz NOT NULL,
    failed_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX dead_letters_tenant ON dead_letters (tenant_id, failed_at);

-- ---------------------------------------------------------------- source of truth
CREATE TABLE records (
    tenant_id              text NOT NULL,
    record_id              text NOT NULL,
    source                 text NOT NULL,
    external_id            text NOT NULL,
    v_ts                   bigint NOT NULL,
    v_tb                   bigint NOT NULL,
    deleted                boolean NOT NULL DEFAULT false,
    text                   text NOT NULL DEFAULT '',
    author                 text NOT NULL DEFAULT '',
    created_at             timestamptz NOT NULL,          -- write-once (ClickHouse sort key)
    attrs_s                jsonb NOT NULL DEFAULT '{}',
    attrs_n                jsonb NOT NULL DEFAULT '{}',
    attrs_b                jsonb NOT NULL DEFAULT '{}',
    content_hash           text NOT NULL,
    state_hash             text NOT NULL,
    ingested_at            timestamptz NOT NULL,          -- receipt time of the event that produced this state
    updated_at             timestamptz NOT NULL DEFAULT now(),
    -- classification, denormalised so the projector reads one row from one snapshot (I6/I7)
    category               text NOT NULL DEFAULT '',
    sentiment              text NOT NULL DEFAULT '',
    confidence             real NOT NULL DEFAULT 0,
    class_content_hash     text NOT NULL DEFAULT '',
    class_taxonomy_version integer NOT NULL DEFAULT 0,
    classified_at          timestamptz,
    PRIMARY KEY (tenant_id, record_id)
);

-- Narrow, hot control row per record: flipping these flags must not rewrite the wide row.
CREATE TABLE record_sync (
    tenant_id         text NOT NULL,
    record_id         text NOT NULL,
    row_rev           bigint NOT NULL DEFAULT 1,      -- monotonic per record → ClickHouse version
    dirty             boolean NOT NULL DEFAULT true,
    dirty_since       timestamptz NOT NULL DEFAULT now(),
    classify_state    text NOT NULL DEFAULT 'none'
                      CHECK (classify_state IN ('none', 'pending', 'done', 'skipped_budget', 'failed')),
    pending_since     timestamptz,
    claimed_until     timestamptz,
    classify_attempts integer NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, record_id)
) WITH (fillfactor = 80);
CREATE INDEX record_sync_dirty ON record_sync (dirty_since) WHERE dirty;
CREATE INDEX record_sync_pending ON record_sync (tenant_id, pending_since) WHERE classify_state = 'pending';

-- ---------------------------------------------------------------- classification
CREATE TABLE classifications (
    id               bigserial PRIMARY KEY,
    tenant_id        text NOT NULL,
    record_id        text NOT NULL,
    content_hash     text NOT NULL,
    taxonomy_version integer NOT NULL,
    category         text NOT NULL,
    sentiment        text NOT NULL,
    confidence       real NOT NULL,
    provider         text NOT NULL,
    model            text NOT NULL,
    prompt_version   text NOT NULL,
    tokens_in        integer NOT NULL,
    tokens_out       integer NOT NULL,
    cost_usd         numeric(14, 8) NOT NULL,
    cache_hit        boolean NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX classifications_record ON classifications (tenant_id, record_id, created_at);

CREATE TABLE classify_cache (
    tenant_id        text NOT NULL,
    content_hash     text NOT NULL,
    taxonomy_version integer NOT NULL,
    model            text NOT NULL,
    prompt_version   text NOT NULL,
    category         text NOT NULL,
    sentiment        text NOT NULL,
    confidence       real NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, content_hash, taxonomy_version, model, prompt_version)
);

CREATE TABLE llm_ledger (
    tenant_id  text NOT NULL,
    day        date NOT NULL,
    model      text NOT NULL,
    calls      integer NOT NULL DEFAULT 0,
    items      integer NOT NULL DEFAULT 0,
    tokens_in  bigint NOT NULL DEFAULT 0,
    tokens_out bigint NOT NULL DEFAULT 0,
    cost_usd   numeric(14, 6) NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, day, model)
);
