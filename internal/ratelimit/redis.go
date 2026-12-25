package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketScript runs atomically on Redis and uses Redis server TIME
// to avoid clock skew across horizontally scaled Kubernetes replicas.
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ms = tonumber(data[2])

if tokens == nil or last_ms == nil then
  tokens = burst
  last_ms = now_ms
else
  local elapsed_ms = now_ms - last_ms
  if elapsed_ms > 0 then
    tokens = math.min(burst, tokens + (elapsed_ms / 1000.0) * rate)
    last_ms = now_ms
  end
end

local allowed = 0
local retry_ms = 0
if tokens >= 1.0 then
  tokens = tokens - 1.0
  allowed = 1
else
  local needed = 1.0 - tokens
  retry_ms = math.ceil((needed / rate) * 1000.0)
  if retry_ms < 1 then
    retry_ms = 1
  end
end

local ttl_ms = math.ceil((burst / rate) * 2000.0)
if ttl_ms < 10000 then
  ttl_ms = 10000
end

redis.call("HMSET", key, "tokens", tostring(tokens), "ts", tostring(last_ms))
redis.call("PEXPIRE", key, ttl_ms)

return {allowed, math.floor(tokens), retry_ms}
`)

// RedisLimiter implements distributed token-bucket rate limiting backed by Redis Lua scripts.
type RedisLimiter struct {
	client *redis.Client
	prefix string
}

// NewRedisLimiter creates a RedisLimiter with an optional key prefix.
func NewRedisLimiter(client *redis.Client, prefix string) *RedisLimiter {
	if prefix == "" {
		prefix = "hookrelay:rl:"
	}
	return &RedisLimiter{client: client, prefix: prefix}
}

// Allow atomically checks and consumes a token from Redis for key.
func (r *RedisLimiter) Allow(ctx context.Context, key string, ratePerSec float64, burst int) (Result, error) {
	if burst < 1 {
		burst = 1
	}
	if ratePerSec <= 0 {
		ratePerSec = 1
	}
	vals, err := tokenBucketScript.Run(ctx, r.client, []string{r.prefix + key}, ratePerSec, burst).Int64Slice()
	if err != nil {
		return Result{}, fmt.Errorf("redis rate limit eval: %w", err)
	}
	if len(vals) != 3 {
		return Result{}, fmt.Errorf("unexpected redis rate limit response length: %d", len(vals))
	}
	return Result{
		Allowed:    vals[0] == 1,
		Remaining:  int(vals[1]),
		RetryAfter: time.Duration(vals[2]) * time.Millisecond,
		Limit:      burst,
	}, nil
}
