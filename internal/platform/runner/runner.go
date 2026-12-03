// Package runner holds the background-loop and outbox wiring shared by service binaries.
package runner

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
)

// Every runs fn on an interval until ctx ends. Errors are logged, never fatal.
func Every(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				run, cancel := context.WithTimeout(ctx, interval)
				if err := fn(run); err != nil {
					slog.Warn("background task failed", "task", name, "error", err.Error())
				}
				cancel()
			}
		}
	}()
}

// StartOutbox runs the outbox relay and retention purge for one service database.
func StartOutbox(ctx context.Context, service string, conn *sql.DB) {
	writer := mq.Writer(false)
	relay := &outbox.Relay{
		DB: conn, Producer: writer, Batch: config.Int("OUTBOX_BATCH", 200), ClaimTTL: 30 * time.Second,
		Delivered: obs.Counter("outbox_delivered_total", "Outbox events acknowledged by Kafka", "service").WithLabelValues(service),
		Failed:    obs.Counter("outbox_failed_total", "Outbox events that failed to publish", "service").WithLabelValues(service),
		Lag:       obs.Gauge("outbox_oldest_pending_seconds", "Age of the oldest undelivered outbox event"),
	}
	go func() {
		relay.Run(ctx)
		_ = writer.Close()
	}()
	Every(ctx, "outbox.purge", 10*time.Minute, func(c context.Context) error {
		_, err := outbox.Purge(c, conn, 7*24*time.Hour)
		return err
	})
}
