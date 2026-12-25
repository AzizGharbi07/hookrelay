CREATE TABLE IF NOT EXISTS tenants (
    id               UUID PRIMARY KEY,
    name             TEXT NOT NULL UNIQUE,
    api_key_hash     TEXT NOT NULL UNIQUE,
    rate_limit_rps   DOUBLE PRECISION NOT NULL DEFAULT 100,
    rate_limit_burst INT NOT NULL DEFAULT 200,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS endpoints (
    id                      UUID PRIMARY KEY,
    tenant_id               UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    url                     TEXT NOT NULL,
    signing_secret_current  TEXT NOT NULL,
    signing_secret_previous TEXT NOT NULL DEFAULT '',
    secret_rotated_at       TIMESTAMPTZ,
    max_retries             INT NOT NULL DEFAULT 5,
    timeout_ms              INT NOT NULL DEFAULT 10000,
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS events (
    id              UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    endpoint_id     UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    event_type      TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('pending', 'delivering', 'delivered', 'retrying', 'dead_letter')),
    attempts        INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error      TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_events_tenant_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS delivery_attempts (
    id               BIGSERIAL PRIMARY KEY,
    event_id         UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    tenant_id        UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    endpoint_id      UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    attempt_number   INT NOT NULL,
    status_code      INT NOT NULL DEFAULT 0,
    latency_ms       INT NOT NULL DEFAULT 0,
    response_snippet TEXT NOT NULL DEFAULT '',
    error_message    TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dlq_entries (
    id           UUID PRIMARY KEY,
    event_id     UUID NOT NULL UNIQUE REFERENCES events(id) ON DELETE CASCADE,
    tenant_id    UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    endpoint_id  UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    reason       TEXT NOT NULL,
    replayed_at  TIMESTAMPTZ,
    replay_count INT NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
