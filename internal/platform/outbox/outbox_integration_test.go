//go:build integration

package outbox_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	"github.com/Yanyi-He/shortloop/internal/testutil"
)

// broker records delivered messages and can fail the first attempt for chosen keys.
type broker struct {
	mu        sync.Mutex
	delivered []outbox.Envelope
	keys      []string
	byKey     map[string][]int
	failOnce  map[string]bool
}

func (b *broker) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	werr := make(kafka.WriteErrors, len(msgs))
	failed := false
	for i, m := range msgs {
		if b.failOnce[string(m.Key)] {
			delete(b.failOnce, string(m.Key))
			werr[i] = errors.New("broker unavailable")
			failed = true
			continue
		}
		var env outbox.Envelope
		_ = json.Unmarshal(m.Value, &env)
		var d struct{ Seq int }
		_ = json.Unmarshal(env.Data, &d)
		b.delivered = append(b.delivered, env)
		b.keys = append(b.keys, string(m.Key))
		b.byKey[string(m.Key)] = append(b.byKey[string(m.Key)], d.Seq)
	}
	if failed {
		return werr
	}
	return nil
}

func emit(t *testing.T, conn *sql.DB, key string, seq int) {
	err := db.Tx(context.Background(), conn, func(tx *sql.Tx) error {
		_, err := outbox.Emit(context.Background(), tx, "sl.test.v1", key, "test", map[string]int{"seq": seq}, time.Time{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func setup(t *testing.T) *sql.DB {
	return testutil.MySQL(t, fstest.MapFS{"0001_outbox.sql": {Data: []byte(outbox.Schema + ";\n")}})
}

// Four relays compete for 400 events across 8 keys, with publishes failing for two keys.
// Every event is delivered, and each key stays in order across the retries.
func TestCompetingRelaysPreservePerKeyOrder(t *testing.T) {
	conn := setup(t)
	for seq := 0; seq < 50; seq++ {
		for k := 0; k < 8; k++ {
			emit(t, conn, fmt.Sprintf("video-%d", k), seq)
		}
	}
	b := &broker{byKey: map[string][]int{}, failOnce: map[string]bool{"video-3": true, "video-5": true}}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			relay := &outbox.Relay{DB: conn, Producer: b, Batch: 16, ClaimTTL: 10 * time.Second}
			for ctx.Err() == nil {
				var pending int
				_ = conn.QueryRow(`SELECT COUNT(*) FROM outbox WHERE delivered_at IS NULL`).Scan(&pending)
				if pending == 0 {
					return
				}
				if n, _ := relay.DispatchOnce(ctx); n == 0 {
					time.Sleep(20 * time.Millisecond)
				}
			}
		}()
	}
	// Failed events are retried after a 2 s backoff; pull them forward so the test stays fast.
	go func() {
		for ctx.Err() == nil {
			_, _ = conn.Exec(`UPDATE outbox SET available_at = UTC_TIMESTAMP(6) WHERE delivered_at IS NULL AND available_at > UTC_TIMESTAMP(6)`)
			time.Sleep(200 * time.Millisecond)
		}
	}()
	wg.Wait()
	// The guarantee is at-least-once with per-key order. Duplicates appear only when a claim
	// expires while its relay is still publishing (e.g. a starved machine); consumers dedupe
	// by event ID. Order is checked on first delivery of each event.
	firstSeen := map[string]bool{}
	byKey := map[string][]int{}
	dups := 0
	for i, e := range b.delivered {
		if firstSeen[e.EventID] {
			dups++
			continue
		}
		firstSeen[e.EventID] = true
		key := b.keys[i]
		var d struct{ Seq int }
		_ = json.Unmarshal(e.Data, &d)
		byKey[key] = append(byKey[key], d.Seq)
	}
	if len(firstSeen) != 400 {
		t.Fatalf("%d distinct events delivered, want 400", len(firstSeen))
	}
	for key, seqs := range byKey {
		for i, s := range seqs {
			if s != i {
				t.Fatalf("%s delivered out of order: %v", key, seqs[:min(len(seqs), i+3)])
			}
		}
	}
	t.Logf("400 events, %d redelivered duplicates", dups)
}
