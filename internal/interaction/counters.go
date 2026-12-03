package interaction

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Counters: like and comment counts are the most written values in a short-video app, and a
// single hot video can take thousands of likes per second. Writing a count column in the
// same transaction as the like row would serialize them all on one InnoDB row lock.
//
// Instead the like row (source of truth) and an outbox event commit together; one consumer
// turns events into Redis HINCRBY, deduplicated by event_id so Kafka redelivery cannot
// double-count; and a reconciler periodically recomputes exact counts for touched videos.
// Reads are O(1) from Redis and converge to exact.

const (
	dirtyKey   = "cnt:dirty"
	counterTTL = 7 * 24 * time.Hour
)

func counterKey(videoID string) string { return "cnt:{" + videoID + "}" }

// applyScript: dedupe and increment atomically. KEYS: dedupe key, counter key, dirty set.
var applyScript = redis.NewScript(`
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', 172800) then
  redis.call('HINCRBY', KEYS[2], ARGV[1], tonumber(ARGV[2]))
  redis.call('EXPIRE', KEYS[2], 604800)
  redis.call('SADD', KEYS[3], ARGV[3])
  return 1
end
return 0`)

type Counters struct {
	Redis redis.UniversalClient
	DB    *sql.DB
}

// Apply records one counter delta exactly once per event ID. Returns false for duplicates.
func (c *Counters) Apply(ctx context.Context, eventID, videoID, field string, delta int64) (bool, error) {
	n, err := applyScript.Run(ctx, c.Redis, []string{"evt:" + eventID, counterKey(videoID), dirtyKey},
		field, delta, videoID).Int()
	return n == 1, err
}

type Count struct{ Likes, Comments int64 }

// Read returns counts for ids; Redis misses are filled from video_stats and cached.
func (c *Counters) Read(ctx context.Context, ids []string) (map[string]Count, error) {
	out := make(map[string]Count, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	pipe := c.Redis.Pipeline()
	cmds := make([]*redis.SliceCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HMGet(ctx, counterKey(id), "likes", "comments")
	}
	_, _ = pipe.Exec(ctx) // a Redis outage degrades to the database below
	var missing []any
	for i, id := range ids {
		vals, err := cmds[i].Result()
		if err != nil || (vals[0] == nil && vals[1] == nil) {
			missing = append(missing, id)
			continue
		}
		out[id] = Count{Likes: toInt(vals[0]), Comments: toInt(vals[1])}
	}
	if len(missing) == 0 {
		return out, nil
	}
	rows, err := c.DB.QueryContext(ctx, `SELECT video_id, likes, comments FROM video_stats WHERE video_id IN (`+marks(len(missing))+`)`, missing...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	fill := c.Redis.Pipeline()
	for rows.Next() {
		var id string
		var n Count
		if err := rows.Scan(&id, &n.Likes, &n.Comments); err != nil {
			return out, err
		}
		out[id] = n
		// HSETNX: never overwrite increments that raced in since the miss.
		fill.HSetNX(ctx, counterKey(id), "likes", n.Likes)
		fill.HSetNX(ctx, counterKey(id), "comments", n.Comments)
		fill.Expire(ctx, counterKey(id), counterTTL)
	}
	_, _ = fill.Exec(ctx)
	return out, rows.Err()
}

// Reconcile recomputes exact counts for up to batch recently touched videos. A video touched
// again during reconciliation is re-marked dirty by the consumer and fixed on the next pass.
func (c *Counters) Reconcile(ctx context.Context, batch int64) (int, error) {
	ids, err := c.Redis.SPopN(ctx, dirtyKey, batch).Result()
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	counts := make(map[string]*Count, len(ids))
	for _, id := range ids {
		counts[id] = &Count{}
	}
	if err = c.scan(ctx, `SELECT video_id, COUNT(*) FROM likes WHERE video_id IN (`+marks(len(ids))+`) GROUP BY video_id`, args,
		func(id string, n int64) { counts[id].Likes = n }); err != nil {
		c.Redis.SAdd(ctx, dirtyKey, args...)
		return 0, err
	}
	if err = c.scan(ctx, `SELECT video_id, COUNT(*) FROM comments WHERE removed_at IS NULL AND video_id IN (`+marks(len(ids))+`) GROUP BY video_id`, args,
		func(id string, n int64) { counts[id].Comments = n }); err != nil {
		c.Redis.SAdd(ctx, dirtyKey, args...)
		return 0, err
	}
	now := time.Now().UTC()
	pipe := c.Redis.Pipeline()
	for id, n := range counts {
		if _, err = c.DB.ExecContext(ctx, `INSERT INTO video_stats (video_id, likes, comments, reconciled_at) VALUES (?, ?, ?, ?)
			ON DUPLICATE KEY UPDATE likes = VALUES(likes), comments = VALUES(comments), reconciled_at = VALUES(reconciled_at)`, id, n.Likes, n.Comments, now); err != nil {
			return 0, err
		}
		pipe.HSet(ctx, counterKey(id), "likes", n.Likes, "comments", n.Comments)
		pipe.Expire(ctx, counterKey(id), counterTTL)
	}
	_, err = pipe.Exec(ctx)
	return len(ids), err
}

func (c *Counters) scan(ctx context.Context, q string, args []any, fn func(string, int64)) error {
	rows, err := c.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return err
		}
		fn(id, n)
	}
	return rows.Err()
}

func toInt(v any) int64 {
	switch x := v.(type) {
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	case int64:
		return x
	}
	return 0
}

func marks(n int) string {
	b := make([]byte, 0, n*2)
	for i := 0; i < n; i++ {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '?')
	}
	return string(b)
}

// Delta is one counter change from one event.
type Delta struct {
	EventID, VideoID, Field string
	Delta                   int64
}

// ApplyBatch applies many deltas in one pipeline, each deduplicated by event ID.
// Returns which deltas were new.
func (c *Counters) ApplyBatch(ctx context.Context, items []Delta) ([]bool, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if err := applyScript.Load(ctx, c.Redis).Err(); err != nil {
		return nil, err
	}
	pipe := c.Redis.Pipeline()
	cmds := make([]*redis.Cmd, len(items))
	for i, d := range items {
		cmds[i] = applyScript.EvalSha(ctx, pipe, []string{"evt:" + d.EventID, counterKey(d.VideoID), dirtyKey}, d.Field, d.Delta, d.VideoID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	out := make([]bool, len(items))
	for i, cmd := range cmds {
		n, _ := cmd.Int()
		out[i] = n == 1
	}
	return out, nil
}
