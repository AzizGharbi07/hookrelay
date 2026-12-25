package storage

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Event lifecycle statuses.
const (
	StatusPending    = "pending"
	StatusDelivering = "delivering"
	StatusDelivered  = "delivered"
	StatusRetrying   = "retrying"
	StatusDeadLetter = "dead_letter"
)

var (
	// ErrNotFound indicates a requested record does not exist for the tenant.
	ErrNotFound = errors.New("record not found")
	// ErrConflict indicates a uniqueness constraint conflict.
	ErrConflict = errors.New("record conflict")
)

// Tenant represents an isolated webhook publisher account.
type Tenant struct {
	ID             uuid.UUID
	Name           string
	APIKeyHash     string
	RateLimitRPS   float64
	RateLimitBurst int
	CreatedAt      time.Time
}

// Endpoint represents a registered webhook destination belonging to a tenant.
type Endpoint struct {
	ID              uuid.UUID
	TenantID        uuid.UUID
	URL             string
	SigningCurrent  string
	SigningPrevious string
	SecretRotatedAt *time.Time
	MaxRetries      int
	TimeoutMS       int
	Enabled         bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// Event represents an ingested webhook event scheduled for delivery.
type Event struct {
	ID             uuid.UUID
	TenantID       uuid.UUID
	EndpointID     uuid.UUID
	EventType      string
	IdempotencyKey string
	Payload        json.RawMessage
	Status         string
	Attempts       int
	MaxAttempts    int
	NextAttemptAt  time.Time
	LastError      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// DeliveryAttempt records one outbound HTTP delivery attempt.
type DeliveryAttempt struct {
	ID              int64
	EventID         uuid.UUID
	TenantID        uuid.UUID
	EndpointID      uuid.UUID
	AttemptNumber   int
	StatusCode      int
	LatencyMS       int
	ResponseSnippet string
	ErrorMessage    string
	CreatedAt       time.Time
}

// DLQEntry represents an event routed to the dead-letter queue.
type DLQEntry struct {
	ID          uuid.UUID
	EventID     uuid.UUID
	TenantID    uuid.UUID
	EndpointID  uuid.UUID
	Reason      string
	ReplayedAt  *time.Time
	ReplayCount int
	CreatedAt   time.Time
}

// DeliveryFilter filters delivery listings.
type DeliveryFilter struct {
	EndpointID *uuid.UUID
	Status     string
	Limit      int
	Offset     int
}

// Store defines the persistence contract for hookrelay.
type Store interface {
	Ping(ctx context.Context) error
	Close()

	EnsureTenant(ctx context.Context, name, apiKeyHash string, rps float64, burst int) (Tenant, error)
	GetTenantByAPIKeyHash(ctx context.Context, apiKeyHash string) (Tenant, error)
	GetTenantByID(ctx context.Context, id uuid.UUID) (Tenant, error)

	CreateEndpoint(ctx context.Context, ep Endpoint) (Endpoint, error)
	GetEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID) (Endpoint, error)
	GetEndpointForDelivery(ctx context.Context, endpointID uuid.UUID) (Endpoint, error)
	ListEndpoints(ctx context.Context, tenantID uuid.UUID, limit, offset int) ([]Endpoint, error)
	RotateEndpointSecret(ctx context.Context, tenantID, endpointID uuid.UUID, newSecret string, rotatedAt time.Time) (Endpoint, error)

	CreateEvent(ctx context.Context, ev Event) (saved Event, created bool, err error)
	GetEvent(ctx context.Context, tenantID, eventID uuid.UUID) (Event, []DeliveryAttempt, error)
	GetEventForDelivery(ctx context.Context, eventID uuid.UUID) (Event, error)
	ListDeliveries(ctx context.Context, tenantID uuid.UUID, filter DeliveryFilter) ([]Event, error)

	RecordAttemptAndUpdateEvent(ctx context.Context, att DeliveryAttempt, newStatus string, nextAttemptAt time.Time, lastError string) error
	MoveEventToDLQ(ctx context.Context, att DeliveryAttempt, reason string) (DLQEntry, error)

	ListDLQ(ctx context.Context, tenantID uuid.UUID, onlyUnreplayed bool, limit, offset int) ([]DLQEntry, error)
	ReplayDLQ(ctx context.Context, tenantID, eventID uuid.UUID) (DLQEntry, Event, error)
	ReplayDLQBulk(ctx context.Context, tenantID uuid.UUID, endpointID *uuid.UUID, limit int) ([]Event, error)
}

func clampLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	if limit > 100 {
		return 100
	}
	return limit
}
