// Package outbox implements the transactional outbox: a domain change and the event that
// announces it commit in one MySQL transaction; a relay publishes committed events to Kafka.
//
// Guarantees: at-least-once delivery, and per-key order (an event is not published while an
// older event with the same key is still undelivered). Consumers deduplicate by event_id.
package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
)

const Schema = `CREATE TABLE IF NOT EXISTS outbox (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  event_id CHAR(36) CHARACTER SET ascii NOT NULL,
  topic VARCHAR(80) NOT NULL,
  msg_key VARCHAR(80) NOT NULL,
  payload JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  available_at DATETIME(6) NOT NULL,
  claim_token CHAR(36) CHARACTER SET ascii NULL,
  claim_expires_at DATETIME(6) NULL,
  attempts INT UNSIGNED NOT NULL DEFAULT 0,
  delivered_at DATETIME(6) NULL,
  UNIQUE KEY outbox_event_id (event_id),
  KEY outbox_pending (delivered_at, available_at, id),
  KEY outbox_key_order (msg_key, delivered_at, id)
) ENGINE=InnoDB`

// Envelope is the stable, versioned wire format of every domain event.
type Envelope struct {
	SchemaVersion int             `json:"schema_version"`
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	OccurredAtMS  int64           `json:"occurred_at_ms"`
	Data          json.RawMessage `json:"data"`
}

// Emit writes an event inside the caller's transaction.
func Emit(ctx context.Context, tx *sql.Tx, topic, key, eventType string, data any, availableAt time.Time) (string, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	if availableAt.IsZero() || availableAt.Before(now) {
		availableAt = now
	}
	id := uuid.Must(uuid.NewV7()).String()
	body, err := json.Marshal(Envelope{SchemaVersion: 1, EventID: id, EventType: eventType, OccurredAtMS: now.UnixMilli(), Data: raw})
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox (event_id, topic, msg_key, payload, created_at, available_at)
		VALUES (?, ?, ?, ?, ?, ?)`, id, topic, key, string(body), now, availableAt)
	return id, err
}

type row struct {
	id       uint64
	topic    string
	key      string
	payload  []byte
	attempts int
}

// Producer is the subset of kafka.Writer the relay needs; tests substitute a fake.
type Producer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

type Relay struct {
	DB        *sql.DB
	Producer  Producer
	Batch     int
	ClaimTTL  time.Duration
	Delivered prometheus.Counter
	Failed    prometheus.Counter
	Lag       prometheus.Gauge
}

// claim locks a batch with SKIP LOCKED so several relay replicas share work, and only takes
// the oldest undelivered event per key so retries cannot reorder a key's events.
func (r *Relay) claim(ctx context.Context) ([]row, string, error) {
	token := uuid.NewString()
	tx, err := r.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, "", err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	rows, err := tx.QueryContext(ctx, `
		SELECT o.id, o.topic, o.msg_key, o.payload, o.attempts FROM outbox o
		WHERE o.delivered_at IS NULL AND o.available_at <= ?
		  AND (o.claim_expires_at IS NULL OR o.claim_expires_at <= ?)
		  AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.msg_key = o.msg_key AND p.delivered_at IS NULL AND p.id < o.id)
		ORDER BY o.id LIMIT ? FOR UPDATE SKIP LOCKED`, now, now, r.Batch)
	if err != nil {
		return nil, "", err
	}
	var batch []row
	for rows.Next() {
		var x row
		if err = rows.Scan(&x.id, &x.topic, &x.key, &x.payload, &x.attempts); err != nil {
			rows.Close()
			return nil, "", err
		}
		batch = append(batch, x)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, "", err
	}
	for _, x := range batch {
		if _, err = tx.ExecContext(ctx, `UPDATE outbox SET claim_token = ?, claim_expires_at = ?, attempts = attempts + 1 WHERE id = ?`,
			token, now.Add(r.ClaimTTL), x.id); err != nil {
			return nil, "", err
		}
	}
	// Locks are released here, before any network I/O to the broker.
	return batch, token, tx.Commit()
}

// DispatchOnce publishes one batch and returns how many events were delivered.
func (r *Relay) DispatchOnce(ctx context.Context) (int, error) {
	batch, token, err := r.claim(ctx)
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	msgs := make([]kafka.Message, len(batch))
	for i, x := range batch {
		msgs[i] = kafka.Message{Topic: x.topic, Key: []byte(x.key), Value: x.payload}
	}
	sendCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	sendErr := r.Producer.WriteMessages(sendCtx, msgs...)
	failed := map[int]bool{}
	if sendErr != nil {
		var we kafka.WriteErrors
		if errors.As(sendErr, &we) {
			for i, e := range we {
				failed[i] = e != nil
			}
		} else {
			for i := range batch {
				failed[i] = true
			}
		}
	}
	now := time.Now().UTC()
	delivered := 0
	for i, x := range batch {
		if failed[i] {
			backoff := time.Duration(1<<min(x.attempts, 7)) * time.Second
			_, err = r.DB.ExecContext(ctx, `UPDATE outbox SET claim_token = NULL, claim_expires_at = NULL, available_at = ?
				WHERE id = ? AND claim_token = ? AND delivered_at IS NULL`, now.Add(backoff), x.id, token)
			if r.Failed != nil {
				r.Failed.Inc()
			}
			continue
		}
		// A crash between broker ack and this update redelivers the event; consumers dedupe on event_id.
		_, err = r.DB.ExecContext(ctx, `UPDATE outbox SET claim_token = NULL, claim_expires_at = NULL, delivered_at = ?
			WHERE id = ? AND claim_token = ? AND delivered_at IS NULL`, now, x.id, token)
		delivered++
	}
	if r.Delivered != nil {
		r.Delivered.Add(float64(delivered))
	}
	if sendErr != nil && delivered == 0 {
		return 0, sendErr
	}
	return delivered, err
}

// Run dispatches until ctx ends, backing off when idle or failing.
func (r *Relay) Run(ctx context.Context) {
	idle := 50 * time.Millisecond
	for ctx.Err() == nil {
		n, err := r.DispatchOnce(ctx)
		if err != nil {
			slog.Warn("outbox dispatch failed", "error", err.Error())
		}
		if r.Lag != nil {
			var lag sql.NullFloat64
			_ = r.DB.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND, MIN(created_at), UTC_TIMESTAMP(6)) / 1e6 FROM outbox WHERE delivered_at IS NULL`).Scan(&lag)
			r.Lag.Set(lag.Float64)
		}
		wait := time.Duration(0)
		if err != nil {
			wait = 2 * time.Second
		} else if n == 0 {
			wait = idle
			idle = min(idle*2, time.Second)
		} else {
			idle = 50 * time.Millisecond
		}
		if wait > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
		}
	}
}

// Purge deletes delivered events older than retention, in small batches to keep locks short.
func Purge(ctx context.Context, conn *sql.DB, retention time.Duration) (int64, error) {
	var total int64
	for {
		res, err := conn.ExecContext(ctx, `DELETE FROM outbox WHERE delivered_at IS NOT NULL AND delivered_at < ? ORDER BY id LIMIT 1000`,
			time.Now().UTC().Add(-retention))
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
		if n < 1000 {
			return total, nil
		}
	}
}
