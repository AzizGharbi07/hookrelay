package storage

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is a thread-safe in-memory Store for unit tests without Postgres.
type MemoryStore struct {
	mu          sync.RWMutex
	tenants     map[uuid.UUID]Tenant
	tenantByKey map[string]uuid.UUID
	endpoints   map[uuid.UUID]Endpoint
	events      map[uuid.UUID]Event
	eventByIdem map[string]uuid.UUID
	attempts    map[uuid.UUID][]DeliveryAttempt
	dlq         map[uuid.UUID]DLQEntry // keyed by event ID
	nextAttID   int64
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		tenants:     make(map[uuid.UUID]Tenant),
		tenantByKey: make(map[string]uuid.UUID),
		endpoints:   make(map[uuid.UUID]Endpoint),
		events:      make(map[uuid.UUID]Event),
		eventByIdem: make(map[string]uuid.UUID),
		attempts:    make(map[uuid.UUID][]DeliveryAttempt),
		dlq:         make(map[uuid.UUID]DLQEntry),
	}
}

func (m *MemoryStore) Ping(_ context.Context) error { return nil }
func (m *MemoryStore) Close()                       {}

func idemKey(tenantID uuid.UUID, key string) string {
	return tenantID.String() + "|" + key
}

func (m *MemoryStore) EnsureTenant(_ context.Context, name, apiKeyHash string, rps float64, burst int) (Tenant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id, ok := m.tenantByKey[apiKeyHash]; ok {
		return m.tenants[id], nil
	}
	for _, t := range m.tenants {
		if t.Name == name {
			delete(m.tenantByKey, t.APIKeyHash)
			t.APIKeyHash = apiKeyHash
			t.RateLimitRPS = rps
			t.RateLimitBurst = burst
			m.tenants[t.ID] = t
			m.tenantByKey[apiKeyHash] = t.ID
			return t, nil
		}
	}
	t := Tenant{
		ID:             uuid.New(),
		Name:           name,
		APIKeyHash:     apiKeyHash,
		RateLimitRPS:   rps,
		RateLimitBurst: burst,
		CreatedAt:      time.Now().UTC(),
	}
	m.tenants[t.ID] = t
	m.tenantByKey[apiKeyHash] = t.ID
	return t, nil
}

func (m *MemoryStore) GetTenantByAPIKeyHash(_ context.Context, apiKeyHash string) (Tenant, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.tenantByKey[apiKeyHash]
	if !ok {
		return Tenant{}, ErrNotFound
	}
	return m.tenants[id], nil
}

func (m *MemoryStore) GetTenantByID(_ context.Context, id uuid.UUID) (Tenant, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tenants[id]
	if !ok {
		return Tenant{}, ErrNotFound
	}
	return t, nil
}

func (m *MemoryStore) CreateEndpoint(_ context.Context, ep Endpoint) (Endpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if ep.ID == uuid.Nil {
		ep.ID = uuid.New()
	}
	ep.CreatedAt = now
	ep.UpdatedAt = now
	m.endpoints[ep.ID] = ep
	return ep, nil
}

func (m *MemoryStore) GetEndpoint(_ context.Context, tenantID, endpointID uuid.UUID) (Endpoint, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ep, ok := m.endpoints[endpointID]
	if !ok || ep.TenantID != tenantID {
		return Endpoint{}, ErrNotFound
	}
	return ep, nil
}

func (m *MemoryStore) GetEndpointForDelivery(_ context.Context, endpointID uuid.UUID) (Endpoint, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ep, ok := m.endpoints[endpointID]
	if !ok {
		return Endpoint{}, ErrNotFound
	}
	return ep, nil
}

func (m *MemoryStore) ListEndpoints(_ context.Context, tenantID uuid.UUID, limit, offset int) ([]Endpoint, error) {
	limit = clampLimit(limit)
	if offset < 0 {
		offset = 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var list []Endpoint
	for _, ep := range m.endpoints {
		if ep.TenantID == tenantID {
			list = append(list, ep)
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].CreatedAt.After(list[j].CreatedAt) })
	if offset >= len(list) {
		return []Endpoint{}, nil
	}
	end := offset + limit
	if end > len(list) {
		end = len(list)
	}
	return list[offset:end], nil
}

func (m *MemoryStore) RotateEndpointSecret(_ context.Context, tenantID, endpointID uuid.UUID, newSecret string, rotatedAt time.Time) (Endpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep, ok := m.endpoints[endpointID]
	if !ok || ep.TenantID != tenantID {
		return Endpoint{}, ErrNotFound
	}
	ep.SigningPrevious = ep.SigningCurrent
	ep.SigningCurrent = newSecret
	rt := rotatedAt.UTC()
	ep.SecretRotatedAt = &rt
	ep.UpdatedAt = rt
	m.endpoints[endpointID] = ep
	return ep, nil
}

func (m *MemoryStore) CreateEvent(_ context.Context, ev Event) (Event, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := idemKey(ev.TenantID, ev.IdempotencyKey)
	if existingID, ok := m.eventByIdem[k]; ok {
		return m.events[existingID], false, nil
	}
	now := time.Now().UTC()
	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	if ev.Status == "" {
		ev.Status = StatusPending
	}
	if ev.NextAttemptAt.IsZero() {
		ev.NextAttemptAt = now
	}
	ev.CreatedAt = now
	ev.UpdatedAt = now
	m.events[ev.ID] = ev
	m.eventByIdem[k] = ev.ID
	return ev, true, nil
}

func (m *MemoryStore) GetEvent(_ context.Context, tenantID, eventID uuid.UUID) (Event, []DeliveryAttempt, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ev, ok := m.events[eventID]
	if !ok || ev.TenantID != tenantID {
		return Event{}, nil, ErrNotFound
	}
	atts := make([]DeliveryAttempt, len(m.attempts[eventID]))
	copy(atts, m.attempts[eventID])
	return ev, atts, nil
}

func (m *MemoryStore) GetEventForDelivery(_ context.Context, eventID uuid.UUID) (Event, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ev, ok := m.events[eventID]
	if !ok {
		return Event{}, ErrNotFound
	}
	return ev, nil
}

func (m *MemoryStore) ListDeliveries(_ context.Context, tenantID uuid.UUID, filter DeliveryFilter) ([]Event, error) {
	limit := clampLimit(filter.Limit)
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var list []Event
	for _, ev := range m.events {
		if ev.TenantID != tenantID {
			continue
		}
		if filter.EndpointID != nil && ev.EndpointID != *filter.EndpointID {
			continue
		}
		if filter.Status != "" && ev.Status != filter.Status {
			continue
		}
		list = append(list, ev)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].CreatedAt.After(list[j].CreatedAt) })
	if offset >= len(list) {
		return []Event{}, nil
	}
	end := offset + limit
	if end > len(list) {
		end = len(list)
	}
	return list[offset:end], nil
}

func (m *MemoryStore) RecordAttemptAndUpdateEvent(_ context.Context, att DeliveryAttempt, newStatus string, nextAttemptAt time.Time, lastError string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ev, ok := m.events[att.EventID]
	if !ok {
		return ErrNotFound
	}
	m.nextAttID++
	att.ID = m.nextAttID
	att.CreatedAt = time.Now().UTC()
	m.attempts[att.EventID] = append(m.attempts[att.EventID], att)
	ev.Attempts = att.AttemptNumber
	ev.Status = newStatus
	ev.NextAttemptAt = nextAttemptAt
	ev.LastError = lastError
	ev.UpdatedAt = time.Now().UTC()
	m.events[att.EventID] = ev
	return nil
}

func (m *MemoryStore) MoveEventToDLQ(_ context.Context, att DeliveryAttempt, reason string) (DLQEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ev, ok := m.events[att.EventID]
	if !ok {
		return DLQEntry{}, ErrNotFound
	}
	now := time.Now().UTC()
	m.nextAttID++
	att.ID = m.nextAttID
	att.CreatedAt = now
	m.attempts[att.EventID] = append(m.attempts[att.EventID], att)
	ev.Attempts = att.AttemptNumber
	ev.Status = StatusDeadLetter
	ev.LastError = reason
	ev.UpdatedAt = now
	m.events[att.EventID] = ev

	entry, exists := m.dlq[ev.ID]
	if !exists {
		entry = DLQEntry{
			ID:         uuid.New(),
			EventID:    ev.ID,
			TenantID:   ev.TenantID,
			EndpointID: ev.EndpointID,
			Reason:     reason,
			CreatedAt:  now,
		}
	} else {
		entry.Reason = reason
		entry.ReplayedAt = nil
	}
	m.dlq[ev.ID] = entry
	return entry, nil
}

func (m *MemoryStore) ListDLQ(_ context.Context, tenantID uuid.UUID, onlyUnreplayed bool, limit, offset int) ([]DLQEntry, error) {
	limit = clampLimit(limit)
	if offset < 0 {
		offset = 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var list []DLQEntry
	for _, entry := range m.dlq {
		if entry.TenantID != tenantID {
			continue
		}
		if onlyUnreplayed && entry.ReplayedAt != nil {
			continue
		}
		list = append(list, entry)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].CreatedAt.After(list[j].CreatedAt) })
	if offset >= len(list) {
		return []DLQEntry{}, nil
	}
	end := offset + limit
	if end > len(list) {
		end = len(list)
	}
	return list[offset:end], nil
}

func (m *MemoryStore) ReplayDLQ(_ context.Context, tenantID, eventID uuid.UUID) (DLQEntry, Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.dlq[eventID]
	if !ok || entry.TenantID != tenantID {
		return DLQEntry{}, Event{}, ErrNotFound
	}
	ev, ok := m.events[eventID]
	if !ok {
		return DLQEntry{}, Event{}, ErrNotFound
	}
	now := time.Now().UTC()
	entry.ReplayedAt = &now
	entry.ReplayCount++
	m.dlq[eventID] = entry

	ev.Status = StatusPending
	ev.Attempts = 0
	ev.LastError = ""
	ev.NextAttemptAt = now
	ev.UpdatedAt = now
	m.events[eventID] = ev
	return entry, ev, nil
}

func (m *MemoryStore) ReplayDLQBulk(_ context.Context, tenantID uuid.UUID, endpointID *uuid.UUID, limit int) ([]Event, error) {
	limit = clampLimit(limit)
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	var replayed []Event
	for id, entry := range m.dlq {
		if len(replayed) >= limit {
			break
		}
		if entry.TenantID != tenantID || entry.ReplayedAt != nil {
			continue
		}
		if endpointID != nil && entry.EndpointID != *endpointID {
			continue
		}
		ev, ok := m.events[id]
		if !ok {
			continue
		}
		entry.ReplayedAt = &now
		entry.ReplayCount++
		m.dlq[id] = entry

		ev.Status = StatusPending
		ev.Attempts = 0
		ev.LastError = ""
		ev.NextAttemptAt = now
		ev.UpdatedAt = now
		m.events[id] = ev
		replayed = append(replayed, ev)
	}
	return replayed, nil
}

var _ Store = (*MemoryStore)(nil)
