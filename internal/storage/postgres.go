package storage

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// PostgresStore implements Store on top of pgxpool.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore connects to PostgreSQL and configures the connection pool.
func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	cfg.MaxConns = 25
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

// Pool exposes the underlying pgxpool for integration verification.
func (p *PostgresStore) Pool() *pgxpool.Pool { return p.pool }

// Ping verifies database connectivity.
func (p *PostgresStore) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

// Close shuts down the connection pool.
func (p *PostgresStore) Close() { p.pool.Close() }

// Migrate runs embedded SQL migrations idempotently in lexical order.
func (p *PostgresStore) Migrate(ctx context.Context) error {
	if _, err := p.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`); err != nil {
		return fmt.Errorf("create schema_migrations table: %w", err)
	}

	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("read embedded migrations: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })

	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		version := e.Name()
		var exists bool
		if err := p.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&exists); err != nil {
			return fmt.Errorf("check migration %s: %w", version, err)
		}
		if exists {
			continue
		}

		sqlBytes, err := migrationsFS.ReadFile("migrations/" + version)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", version, err)
		}

		tx, err := p.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin migration tx %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("exec migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", version, err)
		}
	}
	return nil
}

func (p *PostgresStore) EnsureTenant(ctx context.Context, name, apiKeyHash string, rps float64, burst int) (Tenant, error) {
	var t Tenant
	err := p.pool.QueryRow(ctx, `
		INSERT INTO tenants (id, name, api_key_hash, rate_limit_rps, rate_limit_burst)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (name) DO UPDATE SET
			api_key_hash = EXCLUDED.api_key_hash,
			rate_limit_rps = EXCLUDED.rate_limit_rps,
			rate_limit_burst = EXCLUDED.rate_limit_burst
		RETURNING id, name, api_key_hash, rate_limit_rps, rate_limit_burst, created_at
	`, uuid.New(), name, apiKeyHash, rps, burst).Scan(
		&t.ID, &t.Name, &t.APIKeyHash, &t.RateLimitRPS, &t.RateLimitBurst, &t.CreatedAt,
	)
	return t, err
}

func (p *PostgresStore) GetTenantByAPIKeyHash(ctx context.Context, apiKeyHash string) (Tenant, error) {
	var t Tenant
	err := p.pool.QueryRow(ctx, `
		SELECT id, name, api_key_hash, rate_limit_rps, rate_limit_burst, created_at
		FROM tenants WHERE api_key_hash = $1
	`, apiKeyHash).Scan(&t.ID, &t.Name, &t.APIKeyHash, &t.RateLimitRPS, &t.RateLimitBurst, &t.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Tenant{}, ErrNotFound
	}
	return t, err
}

func (p *PostgresStore) GetTenantByID(ctx context.Context, id uuid.UUID) (Tenant, error) {
	var t Tenant
	err := p.pool.QueryRow(ctx, `
		SELECT id, name, api_key_hash, rate_limit_rps, rate_limit_burst, created_at
		FROM tenants WHERE id = $1
	`, id).Scan(&t.ID, &t.Name, &t.APIKeyHash, &t.RateLimitRPS, &t.RateLimitBurst, &t.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Tenant{}, ErrNotFound
	}
	return t, err
}

func (p *PostgresStore) CreateEndpoint(ctx context.Context, ep Endpoint) (Endpoint, error) {
	if ep.ID == uuid.Nil {
		ep.ID = uuid.New()
	}
	err := p.pool.QueryRow(ctx, `
		INSERT INTO endpoints (id, tenant_id, url, signing_secret_current, signing_secret_previous, max_retries, timeout_ms, enabled)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, tenant_id, url, signing_secret_current, signing_secret_previous, secret_rotated_at, max_retries, timeout_ms, enabled, created_at, updated_at
	`, ep.ID, ep.TenantID, ep.URL, ep.SigningCurrent, ep.SigningPrevious, ep.MaxRetries, ep.TimeoutMS, ep.Enabled).Scan(
		&ep.ID, &ep.TenantID, &ep.URL, &ep.SigningCurrent, &ep.SigningPrevious, &ep.SecretRotatedAt,
		&ep.MaxRetries, &ep.TimeoutMS, &ep.Enabled, &ep.CreatedAt, &ep.UpdatedAt,
	)
	return ep, err
}

func (p *PostgresStore) GetEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID) (Endpoint, error) {
	var ep Endpoint
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, url, signing_secret_current, signing_secret_previous, secret_rotated_at, max_retries, timeout_ms, enabled, created_at, updated_at
		FROM endpoints WHERE id = $1 AND tenant_id = $2
	`, endpointID, tenantID).Scan(
		&ep.ID, &ep.TenantID, &ep.URL, &ep.SigningCurrent, &ep.SigningPrevious, &ep.SecretRotatedAt,
		&ep.MaxRetries, &ep.TimeoutMS, &ep.Enabled, &ep.CreatedAt, &ep.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Endpoint{}, ErrNotFound
	}
	return ep, err
}

func (p *PostgresStore) GetEndpointForDelivery(ctx context.Context, endpointID uuid.UUID) (Endpoint, error) {
	var ep Endpoint
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, url, signing_secret_current, signing_secret_previous, secret_rotated_at, max_retries, timeout_ms, enabled, created_at, updated_at
		FROM endpoints WHERE id = $1
	`, endpointID).Scan(
		&ep.ID, &ep.TenantID, &ep.URL, &ep.SigningCurrent, &ep.SigningPrevious, &ep.SecretRotatedAt,
		&ep.MaxRetries, &ep.TimeoutMS, &ep.Enabled, &ep.CreatedAt, &ep.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Endpoint{}, ErrNotFound
	}
	return ep, err
}

func (p *PostgresStore) ListEndpoints(ctx context.Context, tenantID uuid.UUID, limit, offset int) ([]Endpoint, error) {
	limit = clampLimit(limit)
	if offset < 0 {
		offset = 0
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, url, signing_secret_current, signing_secret_previous, secret_rotated_at, max_retries, timeout_ms, enabled, created_at, updated_at
		FROM endpoints
		WHERE tenant_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Endpoint
	for rows.Next() {
		var ep Endpoint
		if err := rows.Scan(
			&ep.ID, &ep.TenantID, &ep.URL, &ep.SigningCurrent, &ep.SigningPrevious, &ep.SecretRotatedAt,
			&ep.MaxRetries, &ep.TimeoutMS, &ep.Enabled, &ep.CreatedAt, &ep.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, ep)
	}
	return out, rows.Err()
}

func (p *PostgresStore) RotateEndpointSecret(ctx context.Context, tenantID, endpointID uuid.UUID, newSecret string, rotatedAt time.Time) (Endpoint, error) {
	var ep Endpoint
	err := p.pool.QueryRow(ctx, `
		UPDATE endpoints
		SET signing_secret_previous = signing_secret_current,
		    signing_secret_current  = $3,
		    secret_rotated_at       = $4,
		    updated_at              = $4
		WHERE id = $1 AND tenant_id = $2
		RETURNING id, tenant_id, url, signing_secret_current, signing_secret_previous, secret_rotated_at, max_retries, timeout_ms, enabled, created_at, updated_at
	`, endpointID, tenantID, newSecret, rotatedAt.UTC()).Scan(
		&ep.ID, &ep.TenantID, &ep.URL, &ep.SigningCurrent, &ep.SigningPrevious, &ep.SecretRotatedAt,
		&ep.MaxRetries, &ep.TimeoutMS, &ep.Enabled, &ep.CreatedAt, &ep.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Endpoint{}, ErrNotFound
	}
	return ep, err
}

func (p *PostgresStore) CreateEvent(ctx context.Context, ev Event) (Event, bool, error) {
	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	if ev.Status == "" {
		ev.Status = StatusPending
	}
	if ev.NextAttemptAt.IsZero() {
		ev.NextAttemptAt = time.Now().UTC()
	}

	var saved Event
	err := p.pool.QueryRow(ctx, `
		INSERT INTO events (id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, $9)
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at, last_error, created_at, updated_at
	`, ev.ID, ev.TenantID, ev.EndpointID, ev.EventType, ev.IdempotencyKey, ev.Payload, ev.Status, ev.MaxAttempts, ev.NextAttemptAt).Scan(
		&saved.ID, &saved.TenantID, &saved.EndpointID, &saved.EventType, &saved.IdempotencyKey, &saved.Payload,
		&saved.Status, &saved.Attempts, &saved.MaxAttempts, &saved.NextAttemptAt, &saved.LastError, &saved.CreatedAt, &saved.UpdatedAt,
	)
	if err == nil {
		return saved, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Event{}, false, err
	}

	// Idempotent duplicate: return existing row.
	err = p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at, last_error, created_at, updated_at
		FROM events WHERE tenant_id = $1 AND idempotency_key = $2
	`, ev.TenantID, ev.IdempotencyKey).Scan(
		&saved.ID, &saved.TenantID, &saved.EndpointID, &saved.EventType, &saved.IdempotencyKey, &saved.Payload,
		&saved.Status, &saved.Attempts, &saved.MaxAttempts, &saved.NextAttemptAt, &saved.LastError, &saved.CreatedAt, &saved.UpdatedAt,
	)
	if err != nil {
		return Event{}, false, err
	}
	return saved, false, nil
}

func (p *PostgresStore) GetEvent(ctx context.Context, tenantID, eventID uuid.UUID) (Event, []DeliveryAttempt, error) {
	var ev Event
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at, last_error, created_at, updated_at
		FROM events WHERE id = $1 AND tenant_id = $2
	`, eventID, tenantID).Scan(
		&ev.ID, &ev.TenantID, &ev.EndpointID, &ev.EventType, &ev.IdempotencyKey, &ev.Payload,
		&ev.Status, &ev.Attempts, &ev.MaxAttempts, &ev.NextAttemptAt, &ev.LastError, &ev.CreatedAt, &ev.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, nil, ErrNotFound
	}
	if err != nil {
		return Event{}, nil, err
	}

	rows, err := p.pool.Query(ctx, `
		SELECT id, event_id, tenant_id, endpoint_id, attempt_number, status_code, latency_ms, response_snippet, error_message, created_at
		FROM delivery_attempts WHERE event_id = $1 ORDER BY attempt_number ASC
	`, eventID)
	if err != nil {
		return Event{}, nil, err
	}
	defer rows.Close()

	var atts []DeliveryAttempt
	for rows.Next() {
		var a DeliveryAttempt
		if err := rows.Scan(&a.ID, &a.EventID, &a.TenantID, &a.EndpointID, &a.AttemptNumber, &a.StatusCode, &a.LatencyMS, &a.ResponseSnippet, &a.ErrorMessage, &a.CreatedAt); err != nil {
			return Event{}, nil, err
		}
		atts = append(atts, a)
	}
	return ev, atts, rows.Err()
}

func (p *PostgresStore) GetEventForDelivery(ctx context.Context, eventID uuid.UUID) (Event, error) {
	var ev Event
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at, last_error, created_at, updated_at
		FROM events WHERE id = $1
	`, eventID).Scan(
		&ev.ID, &ev.TenantID, &ev.EndpointID, &ev.EventType, &ev.IdempotencyKey, &ev.Payload,
		&ev.Status, &ev.Attempts, &ev.MaxAttempts, &ev.NextAttemptAt, &ev.LastError, &ev.CreatedAt, &ev.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	return ev, err
}

func (p *PostgresStore) ListDeliveries(ctx context.Context, tenantID uuid.UUID, filter DeliveryFilter) ([]Event, error) {
	limit := clampLimit(filter.Limit)
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var epArg any
	if filter.EndpointID != nil {
		epArg = *filter.EndpointID
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at, last_error, created_at, updated_at
		FROM events
		WHERE tenant_id = $1
		  AND ($2::uuid IS NULL OR endpoint_id = $2::uuid)
		  AND ($3 = '' OR status = $3)
		ORDER BY created_at DESC
		LIMIT $4 OFFSET $5
	`, tenantID, epArg, filter.Status, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var ev Event
		if err := rows.Scan(
			&ev.ID, &ev.TenantID, &ev.EndpointID, &ev.EventType, &ev.IdempotencyKey, &ev.Payload,
			&ev.Status, &ev.Attempts, &ev.MaxAttempts, &ev.NextAttemptAt, &ev.LastError, &ev.CreatedAt, &ev.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (p *PostgresStore) RecordAttemptAndUpdateEvent(ctx context.Context, att DeliveryAttempt, newStatus string, nextAttemptAt time.Time, lastError string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (event_id, tenant_id, endpoint_id, attempt_number, status_code, latency_ms, response_snippet, error_message)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, att.EventID, att.TenantID, att.EndpointID, att.AttemptNumber, att.StatusCode, att.LatencyMS, att.ResponseSnippet, att.ErrorMessage); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE events
		SET attempts = $2, status = $3, next_attempt_at = $4, last_error = $5, updated_at = NOW()
		WHERE id = $1
	`, att.EventID, att.AttemptNumber, newStatus, nextAttemptAt, lastError); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *PostgresStore) MoveEventToDLQ(ctx context.Context, att DeliveryAttempt, reason string) (DLQEntry, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return DLQEntry{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (event_id, tenant_id, endpoint_id, attempt_number, status_code, latency_ms, response_snippet, error_message)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, att.EventID, att.TenantID, att.EndpointID, att.AttemptNumber, att.StatusCode, att.LatencyMS, att.ResponseSnippet, att.ErrorMessage); err != nil {
		return DLQEntry{}, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE events
		SET attempts = $2, status = $3, last_error = $4, updated_at = NOW()
		WHERE id = $1
	`, att.EventID, att.AttemptNumber, StatusDeadLetter, reason); err != nil {
		return DLQEntry{}, err
	}

	var entry DLQEntry
	if err := tx.QueryRow(ctx, `
		INSERT INTO dlq_entries (id, event_id, tenant_id, endpoint_id, reason)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (event_id) DO UPDATE SET
			reason = EXCLUDED.reason,
			replayed_at = NULL
		RETURNING id, event_id, tenant_id, endpoint_id, reason, replayed_at, replay_count, created_at
	`, uuid.New(), att.EventID, att.TenantID, att.EndpointID, reason).Scan(
		&entry.ID, &entry.EventID, &entry.TenantID, &entry.EndpointID, &entry.Reason, &entry.ReplayedAt, &entry.ReplayCount, &entry.CreatedAt,
	); err != nil {
		return DLQEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return DLQEntry{}, err
	}
	return entry, nil
}

func (p *PostgresStore) ListDLQ(ctx context.Context, tenantID uuid.UUID, onlyUnreplayed bool, limit, offset int) ([]DLQEntry, error) {
	limit = clampLimit(limit)
	if offset < 0 {
		offset = 0
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, event_id, tenant_id, endpoint_id, reason, replayed_at, replay_count, created_at
		FROM dlq_entries
		WHERE tenant_id = $1 AND ($2 = FALSE OR replayed_at IS NULL)
		ORDER BY created_at DESC
		LIMIT $3 OFFSET $4
	`, tenantID, onlyUnreplayed, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DLQEntry
	for rows.Next() {
		var e DLQEntry
		if err := rows.Scan(&e.ID, &e.EventID, &e.TenantID, &e.EndpointID, &e.Reason, &e.ReplayedAt, &e.ReplayCount, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *PostgresStore) ReplayDLQ(ctx context.Context, tenantID, eventID uuid.UUID) (DLQEntry, Event, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return DLQEntry{}, Event{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var entry DLQEntry
	err = tx.QueryRow(ctx, `
		UPDATE dlq_entries
		SET replayed_at = NOW(), replay_count = replay_count + 1
		WHERE tenant_id = $1 AND event_id = $2
		RETURNING id, event_id, tenant_id, endpoint_id, reason, replayed_at, replay_count, created_at
	`, tenantID, eventID).Scan(
		&entry.ID, &entry.EventID, &entry.TenantID, &entry.EndpointID, &entry.Reason, &entry.ReplayedAt, &entry.ReplayCount, &entry.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return DLQEntry{}, Event{}, ErrNotFound
	}
	if err != nil {
		return DLQEntry{}, Event{}, err
	}

	var ev Event
	err = tx.QueryRow(ctx, `
		UPDATE events
		SET status = 'pending', attempts = 0, last_error = '', next_attempt_at = NOW(), updated_at = NOW()
		WHERE id = $1 AND tenant_id = $2
		RETURNING id, tenant_id, endpoint_id, event_type, idempotency_key, payload, status, attempts, max_attempts, next_attempt_at, last_error, created_at, updated_at
	`, eventID, tenantID).Scan(
		&ev.ID, &ev.TenantID, &ev.EndpointID, &ev.EventType, &ev.IdempotencyKey, &ev.Payload,
		&ev.Status, &ev.Attempts, &ev.MaxAttempts, &ev.NextAttemptAt, &ev.LastError, &ev.CreatedAt, &ev.UpdatedAt,
	)
	if err != nil {
		return DLQEntry{}, Event{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return DLQEntry{}, Event{}, err
	}
	return entry, ev, nil
}

func (p *PostgresStore) ReplayDLQBulk(ctx context.Context, tenantID uuid.UUID, endpointID *uuid.UUID, limit int) ([]Event, error) {
	limit = clampLimit(limit)
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var epArg any
	if endpointID != nil {
		epArg = *endpointID
	}
	rows, err := tx.Query(ctx, `
		WITH target AS (
			SELECT event_id FROM dlq_entries
			WHERE tenant_id = $1
			  AND replayed_at IS NULL
			  AND ($2::uuid IS NULL OR endpoint_id = $2::uuid)
			ORDER BY created_at ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		),
		upd_dlq AS (
			UPDATE dlq_entries d
			SET replayed_at = NOW(), replay_count = d.replay_count + 1
			FROM target t
			WHERE d.event_id = t.event_id
			RETURNING d.event_id
		)
		UPDATE events e
		SET status = 'pending', attempts = 0, last_error = '', next_attempt_at = NOW(), updated_at = NOW()
		FROM upd_dlq u
		WHERE e.id = u.event_id
		RETURNING e.id, e.tenant_id, e.endpoint_id, e.event_type, e.idempotency_key, e.payload, e.status, e.attempts, e.max_attempts, e.next_attempt_at, e.last_error, e.created_at, e.updated_at
	`, tenantID, epArg, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var ev Event
		if err := rows.Scan(
			&ev.ID, &ev.TenantID, &ev.EndpointID, &ev.EventType, &ev.IdempotencyKey, &ev.Payload,
			&ev.Status, &ev.Attempts, &ev.MaxAttempts, &ev.NextAttemptAt, &ev.LastError, &ev.CreatedAt, &ev.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

var _ Store = (*PostgresStore)(nil)
