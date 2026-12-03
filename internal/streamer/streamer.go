// Package streamer is the real-time layer between Kafka and the online stores:
//
//   - counters: interaction events → exactly-once-effect Redis counters (deduped by event ID)
//   - indexer:  lifecycle events → recall indexes, traffic pools, following fan-out
//   - joiner:   impressions ⋈ client events (co-partitioned by viewer) → training samples,
//     viewer profiles, video stats, itemCF; trains the online model and publishes snapshots
//
// Consumers work in micro-batches (up to 500 messages or 200 ms): each batch is applied in a
// constant number of pipelined Redis round trips and committed with one offset commit. In a
// larger deployment the joiner is the piece you would move to Flink keyed state; it is written
// so per-key state is small and the join window is explicit.
package streamer

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/cloudwego/kitex/client/callopt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/events"
	"github.com/Yanyi-He/shortloop/internal/interaction"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	"github.com/Yanyi-He/shortloop/internal/recsys/model"
	"github.com/Yanyi-He/shortloop/internal/recsys/store"
	igen "github.com/Yanyi-He/shortloop/kitex_gen/interaction"
)

type Followers interface {
	Followers(ctx context.Context, req *igen.FollowersReq, opts ...callopt.Option) (*igen.FollowersResp, error)
}

// MessageReader is the subset of *kafka.Reader used here.
type MessageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type Streamer struct {
	Store     *store.Store
	Meta      *store.MetaCache
	Counters  *interaction.Counters
	Followers Followers
	Learner   *model.Learner
	Pools     store.PoolRules
	FanoutMax int64         // creators with more followers are pulled, not pushed
	Window    time.Duration // how long an impression waits for engagement

	Processed *prometheus.CounterVec
	BatchSize *prometheus.HistogramVec
	OnlineAUC *prometheus.GaugeVec
	Samples   prometheus.Counter

	mu      sync.Mutex
	pending map[string]*joined
	order   []string
	eval    [model.Tasks]*window
}

type joined struct {
	imp      events.Impression
	exposed  bool
	labels   [model.Tasks]float64
	deadline time.Time
}

const (
	maxPending = 500_000
	MaxBatch   = 500
	BatchWait  = 200 * time.Millisecond
)

func joinKey(viewer, request, video string) string { return viewer + "|" + request + "|" + video }

// Consume reads micro-batches and commits each only after handle succeeds. A failing batch is
// retried with backoff; after five attempts it is logged and skipped so one poison record
// cannot stall a partition forever (downstream state is repaired by reconciliation).
func Consume(ctx context.Context, name string, r MessageReader, s *Streamer, handle func(context.Context, []kafka.Message) error) {
	defer r.Close()
	for ctx.Err() == nil {
		first, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("fetch failed", "consumer", name, "error", err.Error())
				time.Sleep(time.Second)
			}
			continue
		}
		batch := []kafka.Message{first}
		deadline := time.Now().Add(BatchWait)
		for len(batch) < MaxBatch {
			c, cancel := context.WithDeadline(ctx, deadline)
			m, err := r.FetchMessage(c)
			cancel()
			if err != nil {
				break
			}
			batch = append(batch, m)
		}
		for attempt := 0; ctx.Err() == nil; attempt++ {
			if err = handle(ctx, batch); err == nil {
				break
			}
			if attempt >= 5 {
				slog.Error("batch skipped after retries", "consumer", name, "size", len(batch), "error", err.Error())
				break
			}
			time.Sleep(time.Duration(100<<attempt) * time.Millisecond)
		}
		if s != nil && s.Processed != nil {
			s.Processed.WithLabelValues(name).Add(float64(len(batch)))
			s.BatchSize.WithLabelValues(name).Observe(float64(len(batch)))
		}
		if err := r.CommitMessages(ctx, batch...); err != nil && ctx.Err() == nil {
			slog.Warn("commit failed", "consumer", name, "error", err.Error())
		}
	}
}

func decode(msg kafka.Message) (outbox.Envelope, error) {
	var env outbox.Envelope
	if err := json.Unmarshal(msg.Value, &env); err != nil || env.SchemaVersion != 1 {
		return env, errors.New("invalid envelope")
	}
	return env, nil
}

// HandleInteractions maintains like/comment counters and like-driven video stats.
func (s *Streamer) HandleInteractions(ctx context.Context, msgs []kafka.Message) error {
	var deltas []interaction.Delta
	for _, msg := range msgs {
		env, err := decode(msg)
		if err != nil {
			continue
		}
		var d struct {
			VideoID string `json:"video_id"`
			Delta   int64  `json:"delta"`
		}
		if json.Unmarshal(env.Data, &d) != nil || d.VideoID == "" {
			continue
		}
		switch env.EventType {
		case "like.set", "like.unset":
			deltas = append(deltas, interaction.Delta{EventID: env.EventID, VideoID: d.VideoID, Field: "likes", Delta: d.Delta})
		case "comment.added", "comment.removed":
			deltas = append(deltas, interaction.Delta{EventID: env.EventID, VideoID: d.VideoID, Field: "comments", Delta: d.Delta})
		}
	}
	fresh, err := s.Counters.ApplyBatch(ctx, deltas)
	if err != nil {
		return err
	}
	var ids []string
	for i, d := range deltas {
		if fresh[i] && d.Field == "likes" {
			ids = append(ids, d.VideoID)
		}
	}
	meta, err := s.Meta.Get(ctx, ids)
	if err != nil {
		return err
	}
	var eng []store.Engagement
	for i, d := range deltas {
		if fresh[i] && d.Field == "likes" {
			eng = append(eng, store.Engagement{Video: d.VideoID, Category: meta[d.VideoID].Category, Likes: float64(d.Delta)})
		}
	}
	return s.Store.RecordEngagements(ctx, eng)
}

// HandleLifecycle keeps recall indexes in step with publication state (low volume).
func (s *Streamer) HandleLifecycle(ctx context.Context, msgs []kafka.Message) error {
	for _, msg := range msgs {
		env, err := decode(msg)
		if err != nil {
			continue
		}
		var d struct {
			VideoID       string `json:"video_id"`
			CreatorID     int64  `json:"creator_id"`
			Category      string `json:"category"`
			Language      string `json:"language"`
			DurationMS    int64  `json:"duration_ms"`
			PublishedAtMS int64  `json:"published_at_ms"`
		}
		if json.Unmarshal(env.Data, &d) != nil || d.VideoID == "" {
			continue
		}
		switch env.EventType {
		case "video.published":
			if err := s.Store.Publish(ctx, store.Meta{ID: d.VideoID, CreatorID: d.CreatorID, Category: d.Category, Language: d.Language,
				DurationMS: d.DurationMS, PublishedMS: d.PublishedAtMS}); err != nil {
				return err
			}
			if err := s.fanout(ctx, d.CreatorID, d.VideoID, d.PublishedAtMS); err != nil {
				return err
			}
		case "video.unpublished", "video.remove", "video.withdraw":
			if s.Meta != nil {
				s.Meta.Forget(d.VideoID)
			}
			if err := s.Store.Unpublish(ctx, d.VideoID); err != nil {
				return err
			}
		}
	}
	return nil
}

// fanout pushes to follower inboxes (write fan-out) unless the creator is large, in which
// case followers pull from the creator's outbox at read time (read fan-out). The threshold
// trades write amplification on publish against read cost per feed request.
func (s *Streamer) fanout(ctx context.Context, creator int64, video string, publishedMS int64) error {
	var after int64
	for {
		page, err := s.Followers.Followers(ctx, &igen.FollowersReq{CreatorId: creator, AfterUserId: after, Limit: 1000})
		if err != nil {
			return err
		}
		if page.Total > s.FanoutMax {
			return s.Store.MarkBig(ctx, creator, true)
		}
		if after == 0 {
			if err := s.Store.MarkBig(ctx, creator, false); err != nil {
				return err
			}
		}
		if len(page.UserIds) == 0 {
			return nil
		}
		if err := s.Store.PushInbox(ctx, page.UserIds, video, publishedMS); err != nil {
			return err
		}
		after = page.UserIds[len(page.UserIds)-1]
	}
}

// HandleJoin consumes impressions and client events from one co-partitioned reader.
func (s *Streamer) HandleJoin(ctx context.Context, msgs []kafka.Message) error {
	var evs []events.ClientEvent
	s.mu.Lock()
	if s.pending == nil {
		s.pending = map[string]*joined{}
	}
	for _, msg := range msgs {
		switch msg.Topic {
		case impressionsTopic:
			var imp events.Impression
			if json.Unmarshal(msg.Value, &imp) != nil || imp.VideoID == "" {
				continue
			}
			k := joinKey(imp.ViewerKey, imp.RequestID, imp.VideoID)
			if _, ok := s.pending[k]; !ok {
				s.order = append(s.order, k)
			}
			s.pending[k] = &joined{imp: imp, deadline: time.UnixMilli(imp.ServedAtMS).Add(s.Window)}
		case eventsTopic:
			var ev events.ClientEvent
			if json.Unmarshal(msg.Value, &ev) == nil && ev.VideoID != "" && ev.ViewerKey != "" && ev.EventID != "" {
				evs = append(evs, ev)
			}
		}
	}
	for len(s.pending) > maxPending && len(s.order) > 0 { // bound memory under bursts
		delete(s.pending, s.order[0])
		s.order = s.order[1:]
	}
	s.mu.Unlock()
	return s.applyEvents(ctx, evs)
}

func (s *Streamer) applyEvents(ctx context.Context, evs []events.ClientEvent) error {
	if len(evs) == 0 {
		return nil
	}
	ids := make([]string, len(evs))
	for i, ev := range evs {
		ids[i] = ev.EventID
	}
	fresh, err := s.Store.SeenOnce(ctx, "evt:c:", ids, 48*time.Hour) // duplicates: client retries, redelivery
	if err != nil {
		return err
	}
	videos := make([]string, 0, len(evs))
	for _, ev := range evs {
		videos = append(videos, ev.VideoID)
	}
	meta, err := s.Meta.Get(ctx, videos)
	if err != nil {
		return err
	}
	var eng []store.Engagement
	var played []string
	var positives []store.Positive
	s.mu.Lock()
	for i, ev := range evs {
		m, ok := meta[ev.VideoID]
		if !fresh[i] || !ok {
			continue
		}
		finished := ev.Kind == "complete" || (ev.DurationMS > 0 && ev.WatchedMS >= ev.DurationMS*9/10 && ev.Kind != "play")
		if j := s.pending[joinKey(ev.ViewerKey, ev.RequestID, ev.VideoID)]; j != nil {
			switch {
			case ev.Kind == "play":
				j.exposed = true
			case finished:
				j.exposed, j.labels[model.TaskFinish] = true, 1
			case ev.Kind == "like":
				j.exposed, j.labels[model.TaskLike] = true, 1
			case ev.Kind == "follow":
				j.exposed, j.labels[model.TaskFollow] = true, 1
			}
		}
		switch {
		case ev.Kind == "play":
			eng = append(eng, store.Engagement{Video: ev.VideoID, Category: m.Category, Plays: 1})
			played = append(played, ev.VideoID)
		case finished:
			eng = append(eng, store.Engagement{Video: ev.VideoID, Category: m.Category, Finishes: 1, WatchMS: float64(ev.WatchedMS)})
			positives = append(positives, store.Positive{Viewer: ev.ViewerKey, Video: ev.VideoID, Category: m.Category, Creator: m.CreatorID, Weight: 1, CoVisit: true})
		case ev.Kind == "like":
			positives = append(positives, store.Positive{Viewer: ev.ViewerKey, Video: ev.VideoID, Category: m.Category, Creator: m.CreatorID, Weight: 2, CoVisit: true})
		case ev.Kind == "follow":
			positives = append(positives, store.Positive{Viewer: ev.ViewerKey, Video: ev.VideoID, Category: m.Category, Creator: m.CreatorID, Weight: 3})
		case ev.Kind == "pause" && ev.WatchedMS > 0:
			eng = append(eng, store.Engagement{Video: ev.VideoID, Category: m.Category, WatchMS: float64(ev.WatchedMS)})
		}
	}
	s.mu.Unlock()
	if err = s.Store.RecordEngagements(ctx, eng); err != nil {
		return err
	}
	if err = s.Store.AdvancePoolsBatch(ctx, dedupe(played), s.Pools); err != nil {
		return err
	}
	return s.Store.ApplyPositives(ctx, positives, time.Now())
}

func dedupe(ids []string) []string {
	seen := map[string]bool{}
	out := ids[:0:0]
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// FlushJoins emits training samples for impressions whose window has closed. Impressions the
// client never played are dropped, not used as negatives: an unseen item says nothing.
func (s *Streamer) FlushJoins(now time.Time) int {
	s.mu.Lock()
	var ready []*joined
	keep := s.order[:0]
	for _, k := range s.order {
		j := s.pending[k]
		if j == nil {
			continue
		}
		if now.After(j.deadline) {
			if j.exposed {
				ready = append(ready, j)
			}
			delete(s.pending, k)
			continue
		}
		keep = append(keep, k)
	}
	s.order = keep
	s.mu.Unlock()
	for _, j := range ready {
		pred := s.Learner.Update(j.imp.Features, j.labels, now)
		s.record(pred, j.labels)
		if s.Samples != nil {
			s.Samples.Inc()
		}
	}
	return len(ready)
}

const (
	impressionsTopic = "sl.feed.impressions.v1"
	eventsTopic      = "sl.client.events.v1"
)

// window keeps the most recent predictions per task for an online (progressive) AUC.
type window struct {
	scores []float64
	labels []bool
	next   int
}

func (s *Streamer) record(pred, labels [model.Tasks]float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for t := 0; t < model.Tasks; t++ {
		w := s.eval[t]
		if w == nil {
			w = &window{}
			s.eval[t] = w
		}
		if len(w.scores) < 5000 {
			w.scores = append(w.scores, pred[t])
			w.labels = append(w.labels, labels[t] > 0)
		} else {
			w.scores[w.next], w.labels[w.next] = pred[t], labels[t] > 0
			w.next = (w.next + 1) % len(w.scores)
		}
	}
}

// ReportAUC publishes the rolling progressive-validation AUC per task.
func (s *Streamer) ReportAUC() {
	if s.OnlineAUC == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for t, w := range s.eval {
		if w != nil && len(w.scores) >= 200 {
			s.OnlineAUC.WithLabelValues(model.TaskNames[t]).Set(model.AUC(w.scores, w.labels))
		}
	}
}
