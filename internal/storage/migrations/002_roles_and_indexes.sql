CREATE INDEX IF NOT EXISTS idx_endpoints_tenant_created
    ON endpoints (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_tenant_status_created
    ON events (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_endpoint_created
    ON events (endpoint_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_pending_next_attempt
    ON events (next_attempt_at ASC)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX IF NOT EXISTS idx_attempts_event_attempt
    ON delivery_attempts (event_id, attempt_number ASC);

CREATE INDEX IF NOT EXISTS idx_dlq_tenant_unreplayed
    ON dlq_entries (tenant_id, created_at DESC)
    WHERE replayed_at IS NULL;

-- Least-privilege read-only role for analytics, auditing, and support queries.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'hookrelay_ro') THEN
        CREATE ROLE hookrelay_ro NOLOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO hookrelay_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO hookrelay_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO hookrelay_ro;
