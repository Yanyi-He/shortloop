// Package feed serves the three feeds: recommend (multi-channel recall → online model →
// rerank), following (push/pull hybrid) and latest (database keyset).
package feed

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/kitex/client/callopt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/events"
	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/recsys/exp"
	"github.com/Yanyi-He/shortloop/internal/recsys/model"
	"github.com/Yanyi-He/shortloop/internal/recsys/store"
	fgen "github.com/Yanyi-He/shortloop/kitex_gen/feed"
	igen "github.com/Yanyi-He/shortloop/kitex_gen/interaction"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

type VideoAPI interface {
	MGetVideos(ctx context.Context, req *vgen.MGetVideosReq, opts ...callopt.Option) (*vgen.VideoPage, error)
	ListPublished(ctx context.Context, req *vgen.ListReq, opts ...callopt.Option) (*vgen.VideoPage, error)
}

type InteractionAPI interface {
	MGetStats(ctx context.Context, req *igen.MGetStatsReq, opts ...callopt.Option) (*igen.MGetStatsResp, error)
	Followees(ctx context.Context, req *igen.FolloweesReq, opts ...callopt.Option) (*igen.FolloweesResp, error)
}

type ImpressionSink interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

type Service struct {
	Store       *store.Store
	Meta        *store.MetaCache
	Video       VideoAPI
	Interaction InteractionAPI
	Impressions ImpressionSink
	Cursors     cursor.Signer
	Layer       exp.Layer
	Categories  []string
	Now         func() time.Time

	model atomic.Pointer[model.Serving]

	RecallLatency  *prometheus.HistogramVec
	RecallTimeouts prometheus.Counter
	StageLatency   *prometheus.HistogramVec
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// WatchModel polls for new model snapshots and swaps them in atomically; requests in flight
// keep the snapshot they started with.
func (s *Service) WatchModel(ctx context.Context, every time.Duration) {
	var current uint64
	for {
		if v, err := s.Store.ModelVersion(ctx); err == nil && v != current {
			if m, err := s.Store.LoadModel(ctx); err == nil && m != nil {
				s.model.Store(m)
				current = m.Version
				slog.Info("ranking model loaded", "version", m.Version, "weights", len(m.Weights))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

func viewerKey(r *fgen.FeedReq) string {
	if r.ViewerId > 0 {
		return "u:" + strconv.FormatInt(r.ViewerId, 10)
	}
	if r.DeviceId != "" && len(r.DeviceId) <= 64 {
		return "d:" + r.DeviceId
	}
	return ""
}

func limitOf(n int32) int {
	if n <= 0 || n > 20 {
		return 8
	}
	return int(n)
}

func (s *Service) GetFeed(ctx context.Context, r *fgen.FeedReq) (*fgen.FeedResp, error) {
	switch r.Mode {
	case "", "recommend":
		return s.recommend(ctx, r)
	case "following":
		if r.ViewerId <= 0 {
			return nil, errs.New(401, "not_authenticated", "Sign in to see who you follow.")
		}
		return s.following(ctx, r)
	case "latest":
		return s.latest(ctx, r)
	}
	return nil, errs.Invalid("invalid_mode", "Unknown feed.")
}

func (s *Service) observe(stage string, started time.Time) {
	if s.StageLatency != nil {
		s.StageLatency.WithLabelValues(stage).Observe(time.Since(started).Seconds())
	}
}

// recall runs every channel concurrently with its own deadline. A slow or failing channel
// is dropped rather than failing the request: the feed degrades, it does not error.
func (s *Service) recall(ctx context.Context, r *fgen.FeedReq, vk string, profile store.Profile) []Candidate {
	type channel struct {
		name string
		fn   func(context.Context) ([]Candidate, error)
	}
	channels := []channel{
		{"hot", func(c context.Context) ([]Candidate, error) { return s.fromZ(c, "rec:hot", 150, "hot") }},
		{"latest", func(c context.Context) ([]Candidate, error) { return s.fromZ(c, "rec:lt", 50, "latest") }},
		{"boost", func(c context.Context) ([]Candidate, error) { return s.sample(c, "rec:pool:boost", 30, "boost") }},
		{"fresh", func(c context.Context) ([]Candidate, error) { return s.sample(c, "rec:pool:fresh", 30, "fresh") }},
	}
	if r.Category != "" {
		channels = []channel{
			{"hot", func(c context.Context) ([]Candidate, error) {
				return s.fromZ(c, store.CategoryKey("hot", r.Category), 150, "hot")
			}},
			{"latest", func(c context.Context) ([]Candidate, error) {
				return s.fromZ(c, store.CategoryKey("lt", r.Category), 150, "latest")
			}},
		}
	}
	if vk != "" && r.Category == "" {
		channels = append(channels,
			channel{"itemcf", func(c context.Context) ([]Candidate, error) { return s.itemCF(c, vk) }},
			channel{"interest", func(c context.Context) ([]Candidate, error) { return s.interest(c, profile) }},
		)
	}
	if r.ViewerId > 0 && r.Category == "" {
		channels = append(channels, channel{"follow", func(c context.Context) ([]Candidate, error) {
			z, err := s.followingZ(c, r.ViewerId, 0, 60)
			if err != nil {
				return nil, err
			}
			out := make([]Candidate, len(z))
			for i, x := range z {
				out[i] = Candidate{ID: x.id, Source: "follow", Recall: x.score}
			}
			return out, nil
		}})
	}
	// Each channel gets a fixed budget. The budget is enforced here, not through Redis
	// deadlines: a timed-out Redis call would close its connection and, under load, turn
	// into a reconnect storm. A late channel finishes in the background and is ignored.
	type result struct {
		i    int
		list []Candidate
	}
	done := make(chan result, len(channels))
	for i, ch := range channels {
		go func() {
			started := time.Now()
			list, err := ch.fn(ctx)
			if s.RecallLatency != nil {
				s.RecallLatency.WithLabelValues(ch.name).Observe(time.Since(started).Seconds())
			}
			if err != nil {
				slog.Debug("recall channel failed", "channel", ch.name, "error", err.Error())
			}
			done <- result{i, list}
		}()
	}
	results := make([][]Candidate, len(channels))
	budget := time.NewTimer(80 * time.Millisecond)
	defer budget.Stop()
	for received := 0; received < len(channels); received++ {
		select {
		case r := <-done:
			results[r.i] = r.list
		case <-budget.C:
			if s.RecallTimeouts != nil {
				s.RecallTimeouts.Add(float64(len(channels) - received))
			}
			return Merge(results...)
		}
	}
	return Merge(results...)
}

func (s *Service) fromZ(ctx context.Context, key string, n int64, source string) ([]Candidate, error) {
	z, err := s.Store.Top(ctx, key, n)
	if err != nil {
		return nil, err
	}
	out := make([]Candidate, len(z))
	for i, x := range z {
		out[i] = Candidate{ID: x.Member.(string), Source: source, Recall: x.Score}
	}
	return out, nil
}

func (s *Service) sample(ctx context.Context, key string, n int, source string) ([]Candidate, error) {
	ids, err := s.Store.Sample(ctx, key, n)
	if err != nil {
		return nil, err
	}
	out := make([]Candidate, len(ids))
	for i, id := range ids {
		out[i] = Candidate{ID: id, Source: source, Explore: true}
	}
	return out, nil
}

// itemCF expands the viewer's recent positives through co-visitation lists, all in one
// pipelined round trip.
func (s *Service) itemCF(ctx context.Context, vk string) ([]Candidate, error) {
	recent, err := s.Store.Recent(ctx, vk, 10)
	if err != nil || len(recent) == 0 {
		return nil, err
	}
	keys := make([]string, len(recent))
	for i, seed := range recent {
		keys[i] = "rec:cv:" + seed
	}
	lists, err := s.Store.TopMany(ctx, keys, 30)
	if err != nil {
		return nil, err
	}
	scores := map[string]float64{}
	for i, z := range lists {
		for _, x := range z {
			scores[x.Member.(string)] += x.Score / float64(1+i) // more recent seeds weigh more
		}
	}
	out := make([]Candidate, 0, len(scores))
	for id, sc := range scores {
		out = append(out, Candidate{ID: id, Source: "itemcf", Recall: sc})
	}
	return out, nil
}

// interest recalls from the hot lists of the viewer's top three topics, in one round trip.
func (s *Service) interest(ctx context.Context, p store.Profile) ([]Candidate, error) {
	type kv struct {
		c string
		w float64
	}
	var top []kv
	for c, w := range p.Categories {
		top = append(top, kv{c, w})
	}
	sort.Slice(top, func(i, j int) bool { return top[i].w > top[j].w })
	keys := []string{}
	for i := 0; i < len(top) && i < 3; i++ {
		keys = append(keys, store.CategoryKey("hot", top[i].c))
	}
	if len(keys) == 0 {
		return nil, nil
	}
	lists, err := s.Store.TopMany(ctx, keys, 40)
	if err != nil {
		return nil, err
	}
	var out []Candidate
	for i, z := range lists {
		for _, x := range z {
			out = append(out, Candidate{ID: x.Member.(string), Source: "interest", Recall: x.Score / float64(1+i)})
		}
	}
	return out, nil
}

func (s *Service) recommend(ctx context.Context, r *fgen.FeedReq) (*fgen.FeedResp, error) {
	limit := limitOf(r.Limit)
	vk := viewerKey(r)
	variant := s.Layer.Assign(vk)
	now := s.now()

	started := time.Now()
	profile, _ := s.Store.Profile(ctx, vk, now)
	cands := s.recall(ctx, r, vk, profile)
	s.observe("recall", started)

	// Filter (seen), then pre-rank: a cheap cut to the best ~200 by channel priority and
	// recall score, so the full ranker and its feature fetches see a bounded set
	// (recall → pre-rank → rank → rerank).
	started = time.Now()
	ids := make([]string, len(cands))
	for i, c := range cands {
		ids[i] = c.ID
	}
	seen, _ := s.Store.Seen(ctx, vk, ids, now)
	cands = Prerank(cands, seen, PrerankMain, PrerankExplore)
	ids = ids[:0]
	for _, c := range cands {
		ids = append(ids, c.ID)
	}
	meta, err := s.Meta.Get(ctx, ids)
	if err != nil {
		return nil, errs.Unavailable("feed_unavailable", "The feed is temporarily unavailable.")
	}
	stats, _ := s.Store.Stats(ctx, ids)
	kept := make([]Candidate, 0, len(cands))
	var replay []Candidate
	for _, c := range cands {
		m, ok := meta[c.ID]
		if !ok || (r.ViewerId > 0 && m.CreatorID == r.ViewerId) {
			continue
		}
		c.Creator, c.Category = m.CreatorID, m.Category
		if seen[c.ID] {
			c.Source, c.Explore = "replay", false
			replay = append(replay, c)
			continue
		}
		kept = append(kept, c)
	}
	// Never end the feed while published videos exist: when unseen candidates run short
	// (small catalogue, heavy viewer), backfill with already-seen videos, ranked last.
	if len(kept) < limit {
		kept = append(kept, replay[:min(len(replay), limit-len(kept))]...)
	}
	cands = kept
	s.observe("filter", started)

	// Rank with the latest snapshot of the online model.
	started = time.Now()
	m := s.model.Load()
	followed := map[int64]bool{}
	if r.ViewerId > 0 {
		if fe, err := s.Interaction.Followees(ctx, &igen.FolloweesReq{UserId: r.ViewerId, Limit: 500}); err == nil {
			for _, id := range fe.CreatorIds {
				followed[id] = true
			}
		}
	}
	for i := range cands {
		c := &cands[i]
		mt, st := meta[c.ID], stats[c.ID]
		c.Features = model.Features(model.Context{
			ViewerKey: vk, VideoID: c.ID, CreatorID: mt.CreatorID, Category: mt.Category, Language: mt.Language,
			DurationMS: mt.DurationMS, AgeHours: now.Sub(time.UnixMilli(mt.PublishedMS)).Hours(), Source: c.Source,
			Plays: st.Plays, Finishes: st.Finishes, Likes: st.Likes, CatAffinity: profile.Categories[mt.Category],
			CreAffinity: profile.Creators[mt.CreatorID], Follows: followed[mt.CreatorID], Hour: now.UTC().Hour(),
		})
		c.Preds = m.Predict(c.Features)
		c.Score = variant.WFinish*c.Preds[model.TaskFinish] + variant.WLike*c.Preds[model.TaskLike] + variant.WFollow*c.Preds[model.TaskFollow]
		if c.Source == "replay" {
			c.Score -= 10 // always after anything unseen
		}
	}
	page := Rerank(cands, limit, variant.Explore)
	s.observe("rank", started)

	resp, err := s.hydrate(ctx, r, page)
	if err != nil {
		return nil, err
	}
	resp.Experiment = variant.Name
	if len(resp.Items) > 0 {
		resp.NextCursor = "more" // the recommended feed is endless; dedupe is by the seen filter
	}
	served := make([]string, 0, len(resp.Items))
	for _, it := range resp.Items {
		served = append(served, it.Video.Id)
	}
	if err := s.Store.MarkSeen(ctx, vk, served, now); err != nil {
		slog.Warn("seen filter update failed", "error", err.Error())
	}
	s.logImpressions(ctx, r, vk, resp, page, variant.Name, now)
	return resp, nil
}

// hydrate fetches authoritative metadata (dropping anything no longer published) and counts.
func (s *Service) hydrate(ctx context.Context, r *fgen.FeedReq, page []Candidate) (*fgen.FeedResp, error) {
	resp := &fgen.FeedResp{Items: []*fgen.FeedItem{}, RequestId: uuid.Must(uuid.NewV7()).String()}
	if len(page) == 0 {
		return resp, nil
	}
	ids := make([]string, len(page))
	for i, c := range page {
		ids[i] = c.ID
	}
	started := time.Now()
	var vids *vgen.VideoPage
	var stats *igen.MGetStatsResp
	var verr, serr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		vids, verr = s.Video.MGetVideos(ctx, &vgen.MGetVideosReq{Ids: ids, PublishedOnly: true, WithPlayback: true})
	}()
	go func() {
		defer wg.Done()
		creators := make([]int64, 0, len(page))
		for _, c := range page {
			creators = append(creators, c.Creator)
		}
		stats, serr = s.Interaction.MGetStats(ctx, &igen.MGetStatsReq{ViewerId: r.ViewerId, VideoIds: ids, CreatorIds: creators})
	}()
	wg.Wait()
	s.observe("hydrate", started)
	if verr != nil {
		return nil, verr
	}
	byID := map[string]*vgen.Video{}
	for _, v := range vids.Videos {
		byID[v.Id] = v
	}
	for _, c := range page {
		v := byID[c.ID]
		if v == nil {
			continue // unpublished since it was indexed
		}
		item := &fgen.FeedItem{Video: v, Creator: vids.Creators[v.CreatorId], Source: c.Source, Score: c.Score}
		if serr == nil { // counts are decoration: serve without them rather than fail
			if st := stats.Stats[v.Id]; st != nil {
				item.LikeCount, item.CommentCount, item.ViewerLiked = st.LikeCount, st.CommentCount, st.ViewerLiked
			}
			item.ViewerFollowing = stats.Following[v.CreatorId]
		}
		resp.Items = append(resp.Items, item)
	}
	return resp, nil
}

func (s *Service) logImpressions(ctx context.Context, r *fgen.FeedReq, vk string, resp *fgen.FeedResp, page []Candidate, variant string, now time.Time) {
	if s.Impressions == nil || vk == "" {
		return
	}
	byID := map[string]Candidate{}
	for _, c := range page {
		byID[c.ID] = c
	}
	msgs := make([]kafka.Message, 0, len(resp.Items))
	for i, it := range resp.Items {
		c := byID[it.Video.Id]
		body, _ := json.Marshal(events.Impression{
			RequestID: resp.RequestId, ViewerKey: vk, UserID: r.ViewerId, VideoID: c.ID, CreatorID: c.Creator, Category: c.Category,
			Position: i, Source: c.Source, Score: c.Score, Preds: c.Preds, Experiment: variant, Features: c.Features, ServedAtMS: now.UnixMilli(),
		})
		msgs = append(msgs, kafka.Message{Topic: mq.TopicImpressions, Key: []byte(vk), Value: body})
	}
	// Async writer: impression logging never adds latency to the feed.
	if err := s.Impressions.WriteMessages(ctx, msgs...); err != nil {
		slog.Warn("impression log dropped", "error", err.Error())
	}
}

type zItem struct {
	id    string
	score float64
}

func (s *Service) followingZ(ctx context.Context, user int64, beforeMS int64, n int64) ([]zItem, error) {
	fe, err := s.Interaction.Followees(ctx, &igen.FolloweesReq{UserId: user, Limit: 2000})
	if err != nil {
		return nil, err
	}
	big, err := s.Store.BigAmong(ctx, fe.CreatorIds)
	if err != nil {
		return nil, err
	}
	z, err := s.Store.FollowingPage(ctx, user, big, beforeMS, n)
	if err != nil {
		return nil, err
	}
	out := make([]zItem, len(z))
	for i, x := range z {
		out[i] = zItem{id: x.Member.(string), score: x.Score}
	}
	return out, nil
}

type followCursor struct {
	BeforeMS int64 `json:"b"`
	User     int64 `json:"u"`
}

func (s *Service) following(ctx context.Context, r *fgen.FeedReq) (*fgen.FeedResp, error) {
	limit := limitOf(r.Limit)
	var c followCursor
	if r.Cursor != "" {
		if err := s.Cursors.Open("feed.following", r.Cursor, &c); err != nil {
			return nil, err
		}
		if c.User != r.ViewerId {
			return nil, errs.Invalid("invalid_cursor", "Refresh to continue.")
		}
	}
	z, err := s.followingZ(ctx, r.ViewerId, c.BeforeMS, int64(limit+1))
	if err != nil {
		return nil, errs.Unavailable("feed_unavailable", "The feed is temporarily unavailable.")
	}
	page := make([]Candidate, 0, limit)
	for i, x := range z {
		if i == limit {
			break
		}
		page = append(page, Candidate{ID: x.id, Source: "follow"})
	}
	meta, _ := s.Store.Meta(ctx, idsOf(page))
	for i := range page {
		page[i].Creator = meta[page[i].ID].CreatorID
	}
	resp, err := s.hydrate(ctx, r, page)
	if err != nil {
		return nil, err
	}
	if len(z) > limit {
		resp.NextCursor = s.Cursors.Sign("feed.following", followCursor{BeforeMS: int64(z[limit-1].score), User: r.ViewerId})
	}
	return resp, nil
}

func idsOf(c []Candidate) []string {
	out := make([]string, len(c))
	for i, x := range c {
		out[i] = x.ID
	}
	return out
}

func (s *Service) latest(ctx context.Context, r *fgen.FeedReq) (*fgen.FeedResp, error) {
	vids, err := s.Video.ListPublished(ctx, &vgen.ListReq{Cursor: r.Cursor, Limit: int32(limitOf(r.Limit)), Category: r.Category})
	if err != nil {
		return nil, err
	}
	page := make([]Candidate, len(vids.Videos))
	for i, v := range vids.Videos {
		page[i] = Candidate{ID: v.Id, Source: "latest", Creator: v.CreatorId}
	}
	resp, err := s.hydrate(ctx, r, page)
	if err != nil {
		return nil, err
	}
	resp.NextCursor = vids.NextCursor
	return resp, nil
}
