package store

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Batch operations: the stream processor applies a whole micro-batch of events in a constant
// number of pipelined round trips instead of several per event.

type Engagement struct {
	Video, Category                 string
	Plays, Finishes, Likes, WatchMS float64
}

// RecordEngagements aggregates deltas per video and writes them in one pipeline.
func (s *Store) RecordEngagements(ctx context.Context, items []Engagement) error {
	agg := map[string]*Engagement{}
	for _, e := range items {
		a := agg[e.Video]
		if a == nil {
			a = &Engagement{Video: e.Video, Category: e.Category}
			agg[e.Video] = a
		}
		a.Plays += e.Plays
		a.Finishes += e.Finishes
		a.Likes += e.Likes
		a.WatchMS += e.WatchMS
	}
	if len(agg) == 0 {
		return nil
	}
	pipe := s.R.Pipeline()
	for _, a := range agg {
		for field, v := range map[string]float64{"plays": a.Plays, "finishes": a.Finishes, "likes": a.Likes, "watch_ms": a.WatchMS} {
			if v != 0 {
				pipe.HIncrByFloat(ctx, vs(a.Video), field, v)
			}
		}
		if gain := WPlay*a.Plays + WFinish*a.Finishes + WLike*a.Likes; gain > 0 {
			pipe.ZIncrBy(ctx, "rec:hot", gain, a.Video)
			if a.Category != "" {
				pipe.ZIncrBy(ctx, cat("hot", a.Category), gain, a.Video)
			}
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

// AdvancePoolsBatch evaluates pool graduation for videos that just received plays:
// one read pipeline, one write pipeline.
func (s *Store) AdvancePoolsBatch(ctx context.Context, ids []string, r PoolRules) error {
	if len(ids) == 0 {
		return nil
	}
	read := s.R.Pipeline()
	type q struct {
		fresh, boost *redis.FloatCmd
		stats        *redis.SliceCmd
	}
	qs := make([]q, len(ids))
	for i, id := range ids {
		qs[i] = q{read.ZScore(ctx, "rec:pool:fresh", id), read.ZScore(ctx, "rec:pool:boost", id),
			read.HMGet(ctx, vs(id), "plays", "finishes", "likes")}
	}
	if _, err := read.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	write := s.R.Pipeline()
	n := 0
	for i, id := range ids {
		inFresh, inBoost := qs[i].fresh.Err() == nil, qs[i].boost.Err() == nil
		v := qs[i].stats.Val()
		plays, finishes, likes := f(v, 0), f(v, 1), f(v, 2)
		good := plays > 0 && (finishes/plays >= r.MinFinishRate || likes/plays >= r.MinLikeRate)
		switch {
		case inFresh && plays >= float64(r.FreshPlays):
			write.ZRem(ctx, "rec:pool:fresh", id)
			if good {
				write.ZAdd(ctx, "rec:pool:boost", redis.Z{Score: finishes / plays, Member: id})
			}
			n++
		case inBoost && plays >= float64(r.BoostPlays):
			write.ZRem(ctx, "rec:pool:boost", id)
			if good {
				write.ZIncrBy(ctx, "rec:hot", 50, id)
			}
			n++
		}
	}
	if n == 0 {
		return nil
	}
	_, err := write.Exec(ctx)
	return err
}

// Positive is one positive engagement (finish, like or follow) by a viewer.
type Positive struct {
	Viewer, Video, Category string
	Creator                 int64
	Weight                  float64
	CoVisit                 bool // finishes and likes link items; follows do not
}

// ApplyPositives updates profiles, recent-positive lists and itemCF co-visitation for a batch.
// Callers own the viewer keys (partitioning), so read-modify-write is race-free.
func (s *Store) ApplyPositives(ctx context.Context, items []Positive, now time.Time) error {
	if len(items) == 0 {
		return nil
	}
	type field struct{ viewer, name string }
	weights := map[field]float64{}
	viewers := map[string]bool{}
	for _, p := range items {
		weights[field{p.Viewer, "c:" + p.Category}] += p.Weight
		weights[field{p.Viewer, "r:" + strconv.FormatInt(p.Creator, 10)}] += p.Weight
		viewers[p.Viewer] = true
	}
	read := s.R.Pipeline()
	cur := map[field]*redis.SliceCmd{}
	for fl := range weights {
		cur[fl] = read.HMGet(ctx, "rec:up:"+fl.viewer, fl.name)
	}
	recent := map[string]*redis.StringSliceCmd{}
	for v := range viewers {
		recent[v] = read.LRange(ctx, "rec:ur:"+v, 0, 19)
	}
	if _, err := read.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	write := s.R.Pipeline()
	stamp := "|" + strconv.FormatInt(now.Unix(), 10)
	for fl, w := range weights {
		old := 0.0
		if v := cur[fl].Val(); len(v) == 1 && v[0] != nil {
			old = decayed(v[0].(string), now)
		}
		write.HSet(ctx, "rec:up:"+fl.viewer, fl.name, strconv.FormatFloat(old+w, 'f', 4, 64)+stamp)
	}
	lists := map[string][]string{}
	for v, cmd := range recent {
		lists[v] = cmd.Val()
		write.Expire(ctx, "rec:up:"+v, 60*24*time.Hour)
	}
	touched := map[string]bool{}
	for _, p := range items {
		if !p.CoVisit {
			continue
		}
		for i, other := range lists[p.Viewer] {
			if other == p.Video || i >= 20 {
				continue
			}
			w := 1 / float64(1+i)
			write.ZIncrBy(ctx, "rec:cv:"+other, w, p.Video)
			write.ZIncrBy(ctx, "rec:cv:"+p.Video, w, other)
			touched[other] = true
		}
		touched[p.Video] = true
		lists[p.Viewer] = append([]string{p.Video}, without(lists[p.Viewer], p.Video)...)
		write.LRem(ctx, "rec:ur:"+p.Viewer, 0, p.Video)
		write.LPush(ctx, "rec:ur:"+p.Viewer, p.Video)
	}
	for v := range viewers {
		write.LTrim(ctx, "rec:ur:"+v, 0, maxRecent-1)
		write.Expire(ctx, "rec:ur:"+v, 30*24*time.Hour)
	}
	for id := range touched {
		write.ZRemRangeByRank(ctx, "rec:cv:"+id, 0, -maxCovisit-1)
	}
	_, err := write.Exec(ctx)
	return err
}

func without(list []string, x string) []string {
	out := list[:0:0]
	for _, y := range list {
		if y != x {
			out = append(out, y)
		}
	}
	return out
}

// SeenOnce reports, for each event ID, whether it is new (SET NX), in one pipeline.
func (s *Store) SeenOnce(ctx context.Context, prefix string, ids []string, ttl time.Duration) ([]bool, error) {
	pipe := s.R.Pipeline()
	cmds := make([]*redis.BoolCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.SetNX(ctx, prefix+id, 1, ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make([]bool, len(ids))
	for i, c := range cmds {
		out[i] = c.Val()
	}
	return out, nil
}
