package gateway

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Token bucket in one Lua script, so concurrent gateway replicas share a single atomic limit.
// KEYS[1] bucket; ARGV: capacity, refill per second, now (ms), cost. Returns {allowed, retry_ms}.
var bucketScript = redis.NewScript(`
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local b = redis.call('HMGET', KEYS[1], 't', 'ts')
local tokens = tonumber(b[1]) or cap
local ts = tonumber(b[2]) or now
tokens = math.min(cap, tokens + (now - ts) / 1000 * rate)
local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 't', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / rate * 1000) + 1000)
return {allowed, retry}`)

type Limit struct {
	Capacity  float64
	PerSecond float64
}

var Limits = map[string]Limit{
	"read":   {Capacity: 120, PerSecond: 5},
	"write":  {Capacity: 30, PerSecond: 0.5},
	"upload": {Capacity: 10, PerSecond: 0.1},
	"events": {Capacity: 300, PerSecond: 10},
}

type Limiter struct {
	R redis.UniversalClient
}

// Allow reports whether actor may spend one token in class; retry is set when denied.
func (l *Limiter) Allow(ctx context.Context, class, actor string) (bool, time.Duration, error) {
	lim := Limits[class]
	res, err := bucketScript.Run(ctx, l.R, []string{"gw:rl:{" + class + ":" + actor + "}"},
		lim.Capacity, lim.PerSecond, time.Now().UnixMilli(), 1).Int64Slice()
	if err != nil {
		return false, 0, err
	}
	return res[0] == 1, time.Duration(res[1]) * time.Millisecond, nil
}
