// Package rds configures Redis (or a Redis-protocol store such as Apache Kvrocks).
package rds

import (
	"runtime"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Yanyi-He/shortloop/internal/platform/config"
)

// New returns a pooled client sized for pipelined batch work. Timeouts are generous enough
// that a slow pipeline under load is not mistaken for a dead connection: go-redis closes a
// connection on timeout, and a tight timeout turns load into a reconnect storm.
func New() redis.UniversalClient {
	return redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:           config.List("REDIS_ADDRS", "127.0.0.1:6379"),
		Password:        config.String("REDIS_PASSWORD", ""),
		DialTimeout:     2 * time.Second,
		ReadTimeout:     config.Duration("REDIS_READ_TIMEOUT", time.Second),
		WriteTimeout:    time.Second,
		PoolSize:        config.Int("REDIS_POOL", 8*runtime.GOMAXPROCS(0)),
		MinIdleConns:    config.Int("REDIS_MIN_IDLE", 4*runtime.GOMAXPROCS(0)),
		PoolTimeout:     time.Second,
		ConnMaxIdleTime: 10 * time.Minute,
		MaxRetries:      1,
	})
}
