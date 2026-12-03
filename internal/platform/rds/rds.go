// Package rds configures Redis (or a Redis-protocol store such as Apache Kvrocks).
package rds

import (
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Yanyi-He/shortloop/internal/platform/config"
)

func New() redis.UniversalClient {
	return redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:        config.List("REDIS_ADDRS", "127.0.0.1:6379"),
		Password:     config.String("REDIS_PASSWORD", ""),
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  300 * time.Millisecond,
		WriteTimeout: 300 * time.Millisecond,
		PoolSize:     config.Int("REDIS_POOL", 64),
	})
}
