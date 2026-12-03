// Package store is the recommender's online state in Redis: recall indexes, traffic pools,
// viewer profiles, video statistics, the seen filter and published model snapshots.
//
// Key layout (all keys are namespaced "rec:"):
//
//	rec:vm:{vid}          HASH  video meta for ranking (creator, cat, lang, dur, pub)
//	rec:vs:{vid}          HASH  video stats: plays, finishes, likes, watch_ms
//	rec:lt / lt:c:{cat}   ZSET  latest published, score = publish ms
//	rec:hot / hot:c:{cat} ZSET  time-decayed engagement
//	rec:pool:fresh|boost  ZSET  tiered traffic pools for new videos
//	rec:cv:{vid}          ZSET  item-item co-engagement (itemCF recall)
//	rec:up:{viewer}       HASH  decayed category/creator affinity
//	rec:ur:{viewer}       LIST  recent positive videos
//	rec:ib:{user}         ZSET  following inbox (push fan-out)
//	rec:ob:{creator}      ZSET  creator outbox (pulled for large creators)
//	rec:big               SET   creators above the fan-out threshold
//	rec:sn:{viewer}:{day} STRING bitmap Bloom filter of seen videos
//	rec:model:*                  model snapshot and checkpoint
package store

import (
	"bytes"
	"context"
	"errors"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Yanyi-He/shortloop/internal/recsys/model"
)

type Store struct {
	R redis.UniversalClient
}

const (
	maxIndex        = 5000
	maxHot          = 3000
	maxCovisit      = 200
	maxRecent       = 30
	maxInbox        = 1000
	profileHalfLife = 7 * 24 * time.Hour
)

func vm(id string) string         { return "rec:vm:" + id }
func vs(id string) string         { return "rec:vs:" + id }
func cat(prefix, c string) string { return "rec:" + prefix + ":c:" + c }

type Meta struct {
	ID          string
	CreatorID   int64
	Category    string
	Language    string
	DurationMS  int64
	PublishedMS int64
}

// Publish indexes a newly published video in latest, category and the fresh pool.
func (s *Store) Publish(ctx context.Context, m Meta) error {
	pipe := s.R.TxPipeline()
	pipe.HSet(ctx, vm(m.ID), "creator", m.CreatorID, "cat", m.Category, "lang", m.Language, "dur", m.DurationMS, "pub", m.PublishedMS)
	score := float64(m.PublishedMS)
	for _, key := range []string{"rec:lt", cat("lt", m.Category)} {
		pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: m.ID})
		pipe.ZRemRangeByRank(ctx, key, 0, -maxIndex-1)
	}
	pipe.ZAdd(ctx, "rec:pool:fresh", redis.Z{Score: score, Member: m.ID})
	pipe.ZAdd(ctx, outbox(m.CreatorID), redis.Z{Score: score, Member: m.ID})
	pipe.ZRemRangeByRank(ctx, outbox(m.CreatorID), 0, -maxInbox-1)
	_, err := pipe.Exec(ctx)
	return err
}

// Unpublish removes a video from every shared index. Inboxes are filtered at read time.
func (s *Store) Unpublish(ctx context.Context, id string) error {
	m, err := s.Meta(ctx, []string{id})
	if err != nil {
		return err
	}
	pipe := s.R.TxPipeline()
	keys := []string{"rec:lt", "rec:hot", "rec:pool:fresh", "rec:pool:boost"}
	if meta, ok := m[id]; ok {
		keys = append(keys, cat("lt", meta.Category), cat("hot", meta.Category), outbox(meta.CreatorID))
	}
	for _, k := range keys {
		pipe.ZRem(ctx, k, id)
	}
	pipe.Del(ctx, vm(id), "rec:cv:"+id)
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Store) Meta(ctx context.Context, ids []string) (map[string]Meta, error) {
	pipe := s.R.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, vm(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make(map[string]Meta, len(ids))
	for i, id := range ids {
		h := cmds[i].Val()
		if len(h) == 0 {
			continue
		}
		creator, _ := strconv.ParseInt(h["creator"], 10, 64)
		dur, _ := strconv.ParseInt(h["dur"], 10, 64)
		pub, _ := strconv.ParseInt(h["pub"], 10, 64)
		out[id] = Meta{ID: id, CreatorID: creator, Category: h["cat"], Language: h["lang"], DurationMS: dur, PublishedMS: pub}
	}
	return out, nil
}

type Stats struct{ Plays, Finishes, Likes, WatchMS float64 }

func (s *Store) Stats(ctx context.Context, ids []string) (map[string]Stats, error) {
	pipe := s.R.Pipeline()
	cmds := make([]*redis.SliceCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HMGet(ctx, vs(id), "plays", "finishes", "likes", "watch_ms")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make(map[string]Stats, len(ids))
	for i, id := range ids {
		v := cmds[i].Val()
		out[id] = Stats{Plays: f(v, 0), Finishes: f(v, 1), Likes: f(v, 2), WatchMS: f(v, 3)}
	}
	return out, nil
}

func f(v []any, i int) float64 {
	if i >= len(v) || v[i] == nil {
		return 0
	}
	x, _ := strconv.ParseFloat(v[i].(string), 64)
	return x
}

// Engagement weights for hot scores.
const (
	WPlay   = 1.0
	WFinish = 3.0
	WLike   = 6.0
	WFollow = 10.0
)

// RecordEngagement updates video stats and the hot indexes.
func (s *Store) RecordEngagement(ctx context.Context, id, category string, plays, finishes, likes, watchMS float64) error {
	pipe := s.R.Pipeline()
	if plays != 0 {
		pipe.HIncrByFloat(ctx, vs(id), "plays", plays)
	}
	if finishes != 0 {
		pipe.HIncrByFloat(ctx, vs(id), "finishes", finishes)
	}
	if likes != 0 {
		pipe.HIncrByFloat(ctx, vs(id), "likes", likes)
	}
	if watchMS != 0 {
		pipe.HIncrByFloat(ctx, vs(id), "watch_ms", watchMS)
	}
	gain := WPlay*plays + WFinish*finishes + WLike*likes
	if gain > 0 {
		pipe.ZIncrBy(ctx, "rec:hot", gain, id)
		if category != "" {
			pipe.ZIncrBy(ctx, cat("hot", category), gain, id)
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

// DecayHot multiplies hot scores by factor and trims, giving exponential time decay when
// run on a fixed schedule (e.g. 0.95 every 10 minutes ≈ 2.25 h half-life).
func (s *Store) DecayHot(ctx context.Context, categories []string, factor float64) error {
	keys := []string{"rec:hot"}
	for _, c := range categories {
		keys = append(keys, cat("hot", c))
	}
	for _, k := range keys {
		if err := s.R.ZUnionStore(ctx, k, &redis.ZStore{Keys: []string{k}, Weights: []float64{factor}}).Err(); err != nil {
			return err
		}
		s.R.ZRemRangeByScore(ctx, k, "-inf", "0.01")
		s.R.ZRemRangeByRank(ctx, k, 0, -maxHot-1)
	}
	return nil
}

// Pool thresholds for the tiered traffic pools ("叠加推荐"): a new video gets a small, fixed
// audience; only videos that hold it graduate to a larger pool.
type PoolRules struct {
	FreshPlays, BoostPlays int
	MinFinishRate          float64
	MinLikeRate            float64
}

func DefaultPoolRules() PoolRules {
	return PoolRules{FreshPlays: 30, BoostPlays: 300, MinFinishRate: 0.30, MinLikeRate: 0.04}
}

// AdvancePools moves a video between pools after enough plays. Returns the pool it lands in.
func (s *Store) AdvancePools(ctx context.Context, id string, r PoolRules) (string, error) {
	st, err := s.Stats(ctx, []string{id})
	if err != nil {
		return "", err
	}
	x := st[id]
	good := x.Plays > 0 && (x.Finishes/x.Plays >= r.MinFinishRate || x.Likes/x.Plays >= r.MinLikeRate)
	inFresh := s.R.ZScore(ctx, "rec:pool:fresh", id).Err() == nil
	inBoost := s.R.ZScore(ctx, "rec:pool:boost", id).Err() == nil
	switch {
	case inFresh && x.Plays >= float64(r.FreshPlays):
		s.R.ZRem(ctx, "rec:pool:fresh", id)
		if good {
			s.R.ZAdd(ctx, "rec:pool:boost", redis.Z{Score: x.Finishes / x.Plays, Member: id})
			return "boost", nil
		}
		return "", nil
	case inBoost && x.Plays >= float64(r.BoostPlays):
		s.R.ZRem(ctx, "rec:pool:boost", id)
		if good {
			s.R.ZIncrBy(ctx, "rec:hot", 50, id) // graduates into general distribution
			return "hot", nil
		}
		return "", nil
	}
	if inFresh {
		return "fresh", nil
	}
	if inBoost {
		return "boost", nil
	}
	return "", nil
}

// Affinity is a decayed score stored as "value|unix_seconds".
func decayed(raw string, now time.Time) float64 {
	v, ts, ok := strings.Cut(raw, "|")
	if !ok {
		return 0
	}
	x, _ := strconv.ParseFloat(v, 64)
	t, _ := strconv.ParseInt(ts, 10, 64)
	age := now.Sub(time.Unix(t, 0))
	return x * math.Pow(0.5, age.Hours()/profileHalfLife.Hours())
}

type Profile struct {
	Categories map[string]float64
	Creators   map[int64]float64
}

func (s *Store) Profile(ctx context.Context, viewer string, now time.Time) (Profile, error) {
	h, err := s.R.HGetAll(ctx, "rec:up:"+viewer).Result()
	p := Profile{Categories: map[string]float64{}, Creators: map[int64]float64{}}
	if err != nil {
		return p, err
	}
	for k, v := range h {
		switch {
		case strings.HasPrefix(k, "c:"):
			p.Categories[k[2:]] = decayed(v, now)
		case strings.HasPrefix(k, "r:"):
			id, _ := strconv.ParseInt(k[2:], 10, 64)
			p.Creators[id] = decayed(v, now)
		}
	}
	return p, nil
}

// Reinforce adds weight to a viewer's category and creator affinity and records a recent positive.
// Called only from the partition that owns the viewer key, so read-modify-write is race-free.
func (s *Store) Reinforce(ctx context.Context, viewer, category string, creator int64, weight float64, positiveVideo string, now time.Time) error {
	key := "rec:up:" + viewer
	fields := []string{"c:" + category, "r:" + strconv.FormatInt(creator, 10)}
	cur, err := s.R.HMGet(ctx, key, fields...).Result()
	if err != nil {
		return err
	}
	pipe := s.R.Pipeline()
	for i, field := range fields {
		old := 0.0
		if cur[i] != nil {
			old = decayed(cur[i].(string), now)
		}
		pipe.HSet(ctx, key, field, strconv.FormatFloat(old+weight, 'f', 4, 64)+"|"+strconv.FormatInt(now.Unix(), 10))
	}
	pipe.Expire(ctx, key, 60*24*time.Hour)
	if positiveVideo != "" {
		pipe.LRem(ctx, "rec:ur:"+viewer, 0, positiveVideo)
		pipe.LPush(ctx, "rec:ur:"+viewer, positiveVideo)
		pipe.LTrim(ctx, "rec:ur:"+viewer, 0, maxRecent-1)
		pipe.Expire(ctx, "rec:ur:"+viewer, 30*24*time.Hour)
	}
	_, err = pipe.Exec(ctx)
	return err
}

// CoVisit links a new positive video with the viewer's recent positives (itemCF).
func (s *Store) CoVisit(ctx context.Context, viewer, video string) error {
	recent, err := s.R.LRange(ctx, "rec:ur:"+viewer, 0, 19).Result()
	if err != nil {
		return err
	}
	pipe := s.R.Pipeline()
	for i, other := range recent {
		if other == video {
			continue
		}
		w := 1 / float64(1+i) // closer in time, stronger link
		pipe.ZIncrBy(ctx, "rec:cv:"+other, w, video)
		pipe.ZIncrBy(ctx, "rec:cv:"+video, w, other)
		pipe.ZRemRangeByRank(ctx, "rec:cv:"+other, 0, -maxCovisit-1)
	}
	pipe.ZRemRangeByRank(ctx, "rec:cv:"+video, 0, -maxCovisit-1)
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Store) Recent(ctx context.Context, viewer string, n int64) ([]string, error) {
	return s.R.LRange(ctx, "rec:ur:"+viewer, 0, n-1).Result()
}

func (s *Store) Top(ctx context.Context, key string, n int64) ([]redis.Z, error) {
	return s.R.ZRevRangeWithScores(ctx, key, 0, n-1).Result()
}

// Sample returns n members from a random window of a sorted set. ZRANDMEMBER with a count
// measured 10–16 ms on 5,000-member pools (it blocks single-threaded Redis); a random-offset
// ZRANGE is O(log N + n) and still spreads exposure across the pool over requests.
// TopMany reads the top n of several sorted sets in one pipeline.
func (s *Store) TopMany(ctx context.Context, keys []string, n int64) ([][]redis.Z, error) {
	pipe := s.R.Pipeline()
	cmds := make([]*redis.ZSliceCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.ZRevRangeWithScores(ctx, k, 0, n-1)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make([][]redis.Z, len(keys))
	for i, c := range cmds {
		out[i] = c.Val()
	}
	return out, nil
}

func (s *Store) Sample(ctx context.Context, key string, n int) ([]string, error) {
	size, err := s.R.ZCard(ctx, key).Result()
	if err != nil || size == 0 {
		return nil, err
	}
	start := int64(0)
	if size > int64(n) {
		start = rand.Int64N(size - int64(n) + 1)
	}
	return s.R.ZRange(ctx, key, start, start+int64(n)-1).Result()
}

func CategoryKey(prefix, c string) string { return cat(prefix, c) }

// Following feed: push to inboxes for ordinary creators, pull from outboxes for big ones.

func inbox(user int64) string     { return "rec:ib:" + strconv.FormatInt(user, 10) }
func outbox(creator int64) string { return "rec:ob:" + strconv.FormatInt(creator, 10) }

func (s *Store) PushInbox(ctx context.Context, users []int64, video string, publishedMS int64) error {
	pipe := s.R.Pipeline()
	for _, u := range users {
		pipe.ZAdd(ctx, inbox(u), redis.Z{Score: float64(publishedMS), Member: video})
		pipe.ZRemRangeByRank(ctx, inbox(u), 0, -maxInbox-1)
		pipe.Expire(ctx, inbox(u), 30*24*time.Hour)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) MarkBig(ctx context.Context, creator int64, big bool) error {
	if big {
		return s.R.SAdd(ctx, "rec:big", creator).Err()
	}
	return s.R.SRem(ctx, "rec:big", creator).Err()
}

func (s *Store) BigAmong(ctx context.Context, creators []int64) ([]int64, error) {
	if len(creators) == 0 {
		return nil, nil
	}
	members := make([]any, len(creators))
	for i, c := range creators {
		members[i] = c
	}
	flags, err := s.R.SMIsMember(ctx, "rec:big", members...).Result()
	if err != nil {
		return nil, err
	}
	var out []int64
	for i, ok := range flags {
		if ok {
			out = append(out, creators[i])
		}
	}
	return out, nil
}

// FollowingPage merges the inbox with outboxes of followed big creators, newest first,
// strictly older than beforeMS (keyset). Ties on score are broken by member ID.
func (s *Store) FollowingPage(ctx context.Context, user int64, bigCreators []int64, beforeMS int64, n int64) ([]redis.Z, error) {
	max := "+inf"
	if beforeMS > 0 {
		max = "(" + strconv.FormatInt(beforeMS, 10)
	}
	keys := []string{inbox(user)}
	for _, c := range bigCreators {
		keys = append(keys, outbox(c))
	}
	pipe := s.R.Pipeline()
	cmds := make([]*redis.ZSliceCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.ZRevRangeByScoreWithScores(ctx, k, &redis.ZRangeBy{Max: max, Min: "-inf", Count: n})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	seen := map[string]bool{}
	var all []redis.Z
	for _, c := range cmds {
		for _, z := range c.Val() {
			if id := z.Member.(string); !seen[id] {
				seen[id] = true
				all = append(all, z)
			}
		}
	}
	sortZ(all)
	if int64(len(all)) > n {
		all = all[:n]
	}
	return all, nil
}

func sortZ(z []redis.Z) {
	for i := 1; i < len(z); i++ {
		for j := i; j > 0 && (z[j].Score > z[j-1].Score || (z[j].Score == z[j-1].Score && z[j].Member.(string) > z[j-1].Member.(string))); j-- {
			z[j], z[j-1] = z[j-1], z[j]
		}
	}
}

// Seen filter: a per-viewer, per-day Bloom filter in a Redis bitmap (m = 2^17 bits, k = 4).
// At 500 videos a day the false-positive rate is ~1e-6; a false positive only hides one video.
const (
	bloomBits = 1 << 17
	bloomK    = 4
)

func bloomOffsets(id string) [bloomK]int64 {
	h := fnv.New64a()
	h.Write([]byte(id))
	sum := h.Sum64()
	a, b := uint32(sum), uint32(sum>>32)|1
	var out [bloomK]int64
	for i := range out {
		out[i] = int64((a + uint32(i)*b) % bloomBits)
	}
	return out
}

func seenKey(viewer string, day time.Time) string {
	return "rec:sn:" + viewer + ":" + day.UTC().Format("20060102")
}

// MarkSeen adds ids to today's filter.
func (s *Store) MarkSeen(ctx context.Context, viewer string, ids []string, now time.Time) error {
	if viewer == "" || len(ids) == 0 {
		return nil
	}
	key := seenKey(viewer, now)
	args := make([]any, 0, len(ids)*bloomK*4)
	for _, id := range ids {
		for _, off := range bloomOffsets(id) {
			args = append(args, "SET", "u1", off, 1)
		}
	}
	pipe := s.R.Pipeline()
	pipe.BitField(ctx, key, args...)
	pipe.Expire(ctx, key, 72*time.Hour)
	_, err := pipe.Exec(ctx)
	return err
}

// Seen reports which ids were (probably) shown to viewer today or in the previous two days.
// It fetches each day's 16 KB bitmap with one GET and tests bits locally: three cheap reads
// instead of thousands of BITFIELD sub-commands executing inside single-threaded Redis.
func (s *Store) Seen(ctx context.Context, viewer string, ids []string, now time.Time) (map[string]bool, error) {
	out := map[string]bool{}
	if viewer == "" || len(ids) == 0 {
		return out, nil
	}
	pipe := s.R.Pipeline()
	days := []time.Time{now, now.Add(-24 * time.Hour), now.Add(-48 * time.Hour)}
	cmds := make([]*redis.StringCmd, len(days))
	for i, d := range days {
		cmds[i] = pipe.Get(ctx, seenKey(viewer, d))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return out, err
	}
	for _, c := range cmds {
		bitmap, err := c.Bytes()
		if err != nil || len(bitmap) == 0 {
			continue
		}
		for _, id := range ids {
			if out[id] {
				continue
			}
			all := true
			for _, off := range bloomOffsets(id) {
				i := off / 8
				if i >= int64(len(bitmap)) || bitmap[i]&(0x80>>(off%8)) == 0 { // Redis bit 0 is the MSB of byte 0
					all = false
					break
				}
			}
			if all {
				out[id] = true
			}
		}
	}
	return out, nil
}

// Model distribution: the trainer publishes immutable snapshots; servers poll the version.

func (s *Store) PublishModel(ctx context.Context, snap *model.Serving) error {
	var buf bytes.Buffer
	if err := snap.Encode(&buf); err != nil {
		return err
	}
	pipe := s.R.TxPipeline()
	pipe.Set(ctx, "rec:model:blob", buf.Bytes(), 0)
	pipe.Set(ctx, "rec:model:version", snap.Version, 0)
	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) ModelVersion(ctx context.Context) (uint64, error) {
	v, err := s.R.Get(ctx, "rec:model:version").Uint64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return v, err
}

func (s *Store) LoadModel(ctx context.Context) (*model.Serving, error) {
	blob, err := s.R.Get(ctx, "rec:model:blob").Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return model.Decode(bytes.NewReader(blob))
}

func (s *Store) SaveCheckpoint(ctx context.Context, l *model.Learner) error {
	var buf bytes.Buffer
	if err := l.Checkpoint(&buf); err != nil {
		return err
	}
	return s.R.Set(ctx, "rec:model:checkpoint", buf.Bytes(), 0).Err()
}

func (s *Store) LoadCheckpoint(ctx context.Context, l *model.Learner) error {
	blob, err := s.R.Get(ctx, "rec:model:checkpoint").Bytes()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		return err
	}
	return l.Restore(bytes.NewReader(blob))
}
