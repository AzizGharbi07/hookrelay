package circuitbreaker

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

var allowScript = redis.NewScript(`
local key = KEYS[1]
local half_open_max = tonumber(ARGV[1])

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local vals = redis.call("HMGET", key, "state", "opened_until_ms", "half_open_probes")
local state = vals[1] or "closed"
local opened_until = tonumber(vals[2]) or 0
local probes = tonumber(vals[3]) or 0

if state == "closed" then
  return {"closed", 1, "closed"}
end

if state == "open" then
  if now_ms < opened_until then
    return {"open", 0, "open"}
  end
  redis.call("HMSET", key, "state", "half_open", "half_open_probes", "1", "successes", "0")
  redis.call("PEXPIRE", key, 3600000)
  return {"half_open", 1, "open"}
end

if state == "half_open" then
  if probes < half_open_max then
    redis.call("HINCRBY", key, "half_open_probes", 1)
    redis.call("PEXPIRE", key, 3600000)
    return {"half_open", 1, "half_open"}
  end
  return {"half_open", 0, "half_open"}
end

return {"closed", 1, "closed"}
`)

var successScript = redis.NewScript(`
local key = KEYS[1]
local success_thresh = tonumber(ARGV[1])

local vals = redis.call("HMGET", key, "state", "successes")
local state = vals[1] or "closed"
local successes = tonumber(vals[2]) or 0

local prev = state
redis.call("HSET", key, "failures", "0")

if state == "half_open" then
  successes = successes + 1
  if successes >= success_thresh then
    state = "closed"
    redis.call("HMSET", key, "state", "closed", "successes", "0", "half_open_probes", "0", "opened_until_ms", "0")
  else
    redis.call("HSET", key, "successes", tostring(successes))
  end
end

redis.call("PEXPIRE", key, 3600000)
return {prev, state}
`)

var failureScript = redis.NewScript(`
local key = KEYS[1]
local failure_thresh = tonumber(ARGV[1])
local cooldown_ms = tonumber(ARGV[2])

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local vals = redis.call("HMGET", key, "state", "failures")
local state = vals[1] or "closed"
local failures = (tonumber(vals[2]) or 0) + 1
local prev = state

if state == "half_open" or failures >= failure_thresh then
  state = "open"
  local opened_until = now_ms + cooldown_ms
  redis.call("HMSET", key, "state", "open", "failures", tostring(failures), "successes", "0", "half_open_probes", "0", "opened_until_ms", tostring(opened_until))
else
  redis.call("HMSET", key, "state", state, "failures", tostring(failures), "successes", "0")
end

redis.call("PEXPIRE", key, 3600000)
return {prev, state}
`)

// RedisBreaker coordinates endpoint circuit breaker state across worker pods via Redis Lua scripts.
type RedisBreaker struct {
	client *redis.Client
	cfg    Config
	prefix string
}

// NewRedisBreaker constructs a RedisBreaker.
func NewRedisBreaker(client *redis.Client, cfg Config, prefix string) *RedisBreaker {
	if prefix == "" {
		prefix = "hookrelay:cb:"
	}
	return &RedisBreaker{
		client: client,
		cfg:    cfg.withDefaults(),
		prefix: prefix,
	}
}

// Allow atomically checks whether a delivery attempt is allowed for endpointID.
func (r *RedisBreaker) Allow(ctx context.Context, endpointID string) (State, bool, error) {
	vals, err := allowScript.Run(ctx, r.client, []string{r.prefix + endpointID}, r.cfg.HalfOpenMaxProbes).Slice()
	if err != nil {
		return "", false, fmt.Errorf("redis breaker allow: %w", err)
	}
	if len(vals) != 3 {
		return "", false, fmt.Errorf("unexpected allow script response length: %d", len(vals))
	}
	state := State(fmt.Sprint(vals[0]))
	allowed := fmt.Sprint(vals[1]) == "1"
	prev := State(fmt.Sprint(vals[2]))
	if prev != state && r.cfg.OnTransition != nil {
		r.cfg.OnTransition(endpointID, prev, state)
	}
	return state, allowed, nil
}

// RecordSuccess atomically records a successful delivery for endpointID.
func (r *RedisBreaker) RecordSuccess(ctx context.Context, endpointID string) (State, error) {
	vals, err := successScript.Run(ctx, r.client, []string{r.prefix + endpointID}, r.cfg.SuccessThreshold).StringSlice()
	if err != nil {
		return "", fmt.Errorf("redis breaker success: %w", err)
	}
	prev, next := State(vals[0]), State(vals[1])
	if prev != next && r.cfg.OnTransition != nil {
		r.cfg.OnTransition(endpointID, prev, next)
	}
	return next, nil
}

// RecordFailure atomically records a retryable delivery failure for endpointID.
func (r *RedisBreaker) RecordFailure(ctx context.Context, endpointID string) (State, error) {
	vals, err := failureScript.Run(ctx, r.client, []string{r.prefix + endpointID}, r.cfg.FailureThreshold, r.cfg.Cooldown.Milliseconds()).StringSlice()
	if err != nil {
		return "", fmt.Errorf("redis breaker failure: %w", err)
	}
	prev, next := State(vals[0]), State(vals[1])
	if prev != next && r.cfg.OnTransition != nil {
		r.cfg.OnTransition(endpointID, prev, next)
	}
	return next, nil
}

// Snapshot reads the current circuit breaker state for endpointID.
func (r *RedisBreaker) Snapshot(ctx context.Context, endpointID string) (Snapshot, error) {
	data, err := r.client.HGetAll(ctx, r.prefix+endpointID).Result()
	if err != nil {
		return Snapshot{}, fmt.Errorf("redis breaker snapshot: %w", err)
	}
	snap := Snapshot{
		EndpointID: endpointID,
		State:      StateClosed,
	}
	if s := data["state"]; s != "" {
		snap.State = State(s)
	}
	if v, err := strconv.Atoi(data["failures"]); err == nil {
		snap.ConsecutiveFailures = v
	}
	if v, err := strconv.Atoi(data["successes"]); err == nil {
		snap.ConsecutiveSuccesses = v
	}
	if ms, err := strconv.ParseInt(data["opened_until_ms"], 10, 64); err == nil && ms > 0 {
		snap.OpenedUntil = time.UnixMilli(ms)
		if snap.State == StateOpen && time.Now().After(snap.OpenedUntil) {
			snap.State = StateHalfOpen
		}
	}
	return snap, nil
}

var _ Breaker = (*RedisBreaker)(nil)
