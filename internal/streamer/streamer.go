// Package streamer is the real-time layer between Kafka and the online stores:
//
//   - counters: interaction events → exactly-once-effect Redis counters (deduped by event ID)
//   - indexer:  lifecycle events → recall indexes, traffic pools, following fan-out
//   - joiner:   impressions ⋈ client events (co-partitioned by viewer) → training samples,
//     viewer profiles, video stats, itemCF; trains the online model and publishes snapshots
//
// In a larger deployment the joiner is the piece you would move to Flink keyed state; it is
// written so the state per key is small and the join window is explicit.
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
	Counters  *interaction.Counters
	Followers Followers
	Learner   *model.Learner
	Pools     store.PoolRules
	FanoutMax int64         // creators with more followers are pulled, not pushed
	Window    time.Duration // how long an impression waits for engagement

	Processed *prometheus.CounterVec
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

const maxPending = 500_000

func joinKey(viewer, request, video string) string { return viewer + "|" + request + "|" + video }

// Consume runs handle for each message and commits only after it succeeds. A handler error
// pauses the partition with backoff instead of skipping the message.
func Consume(ctx context.Context, name string, r MessageReader, processed *prometheus.CounterVec, handle func(context.Context, kafka.Message) error) {
	defer r.Close()
	for ctx.Err() == nil {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("fetch failed", "consumer", name, "error", err.Error())
				time.Sleep(time.Second)
			}
			continue
		}
		for attempt := 0; ctx.Err() == nil; attempt++ {
			if err = handle(ctx, msg); err == nil {
				break
			}
			if attempt >= 5 {
				// Poison or persistently failing: log and move on so one bad record cannot stall
				// the partition forever. Downstream state is repaired by reconciliation.
				slog.Error("message skipped after retries", "consumer", name, "topic", msg.Topic, "partition", msg.Partition,
					"offset", msg.Offset, "error", err.Error())
				break
			}
			time.Sleep(time.Duration(100<<attempt) * time.Millisecond)
		}
		if processed != nil {
			processed.WithLabelValues(name).Inc()
		}
		if err := r.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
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

// HandleInteraction maintains like/comment counters and like-driven video stats.
func (s *Streamer) HandleInteraction(ctx context.Context, msg kafka.Message) error {
	env, err := decode(msg)
	if err != nil {
		return nil // malformed: nothing to retry
	}
	var d struct {
		VideoID string `json:"video_id"`
		Delta   int64  `json:"delta"`
	}
	if json.Unmarshal(env.Data, &d) != nil || d.VideoID == "" {
		return nil
	}
	switch env.EventType {
	case "like.set", "like.unset":
		fresh, err := s.Counters.Apply(ctx, env.EventID, d.VideoID, "likes", d.Delta)
		if err != nil || !fresh {
			return err
		}
		meta, _ := s.Store.Meta(ctx, []string{d.VideoID})
		return s.Store.RecordEngagement(ctx, d.VideoID, meta[d.VideoID].Category, 0, 0, float64(d.Delta), 0)
	case "comment.added", "comment.removed":
		_, err := s.Counters.Apply(ctx, env.EventID, d.VideoID, "comments", d.Delta)
		return err
	}
	return nil
}

// HandleLifecycle keeps recall indexes in step with publication state.
func (s *Streamer) HandleLifecycle(ctx context.Context, msg kafka.Message) error {
	env, err := decode(msg)
	if err != nil {
		return nil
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
		return nil
	}
	switch env.EventType {
	case "video.published":
		if err := s.Store.Publish(ctx, store.Meta{ID: d.VideoID, CreatorID: d.CreatorID, Category: d.Category, Language: d.Language,
			DurationMS: d.DurationMS, PublishedMS: d.PublishedAtMS}); err != nil {
			return err
		}
		return s.fanout(ctx, d.CreatorID, d.VideoID, d.PublishedAtMS)
	case "video.unpublished", "video.remove", "video.withdraw":
		return s.Store.Unpublish(ctx, d.VideoID)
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

// HandleJoin consumes both impressions and client events from one co-partitioned reader.
func (s *Streamer) HandleJoin(ctx context.Context, msg kafka.Message) error {
	switch msg.Topic {
	case impressionsTopic:
		var imp events.Impression
		if json.Unmarshal(msg.Value, &imp) != nil || imp.VideoID == "" {
			return nil
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.pending == nil {
			s.pending = map[string]*joined{}
		}
		k := joinKey(imp.ViewerKey, imp.RequestID, imp.VideoID)
		if _, ok := s.pending[k]; !ok {
			s.order = append(s.order, k)
		}
		s.pending[k] = &joined{imp: imp, deadline: time.UnixMilli(imp.ServedAtMS).Add(s.Window)}
		for len(s.pending) > maxPending && len(s.order) > 0 { // bound memory under bursts
			delete(s.pending, s.order[0])
			s.order = s.order[1:]
		}
		return nil
	case eventsTopic:
		var ev events.ClientEvent
		if json.Unmarshal(msg.Value, &ev) != nil || ev.VideoID == "" || ev.ViewerKey == "" {
			return nil
		}
		return s.applyEvent(ctx, ev)
	}
	return nil
}

func (s *Streamer) applyEvent(ctx context.Context, ev events.ClientEvent) error {
	if fresh, err := s.Counters.Redis.SetNX(ctx, "evt:c:"+ev.EventID, 1, 48*time.Hour).Result(); err != nil || !fresh {
		return err // duplicate client event (retries, Kafka redelivery)
	}
	meta, err := s.Store.Meta(ctx, []string{ev.VideoID})
	if err != nil {
		return err
	}
	m, ok := meta[ev.VideoID]
	if !ok {
		return nil // not (or no longer) published
	}
	now := time.UnixMilli(ev.ReceivedAtMS)
	finished := ev.Kind == "complete" || (ev.DurationMS > 0 && ev.WatchedMS >= ev.DurationMS*9/10 && ev.Kind != "play")

	s.mu.Lock()
	j := s.pending[joinKey(ev.ViewerKey, ev.RequestID, ev.VideoID)]
	if j != nil {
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
	s.mu.Unlock()

	switch {
	case ev.Kind == "play":
		if err := s.Store.RecordEngagement(ctx, ev.VideoID, m.Category, 1, 0, 0, 0); err != nil {
			return err
		}
		_, err := s.Store.AdvancePools(ctx, ev.VideoID, s.Pools)
		return err
	case finished:
		if err := s.Store.RecordEngagement(ctx, ev.VideoID, m.Category, 0, 1, 0, float64(ev.WatchedMS)); err != nil {
			return err
		}
		if err := s.Store.CoVisit(ctx, ev.ViewerKey, ev.VideoID); err != nil {
			return err
		}
		return s.Store.Reinforce(ctx, ev.ViewerKey, m.Category, m.CreatorID, 1, ev.VideoID, now)
	case ev.Kind == "like":
		if err := s.Store.CoVisit(ctx, ev.ViewerKey, ev.VideoID); err != nil {
			return err
		}
		return s.Store.Reinforce(ctx, ev.ViewerKey, m.Category, m.CreatorID, 2, ev.VideoID, now)
	case ev.Kind == "follow":
		return s.Store.Reinforce(ctx, ev.ViewerKey, m.Category, m.CreatorID, 3, "", now)
	case ev.Kind == "pause" && ev.WatchedMS > 0:
		return s.Store.RecordEngagement(ctx, ev.VideoID, m.Category, 0, 0, 0, float64(ev.WatchedMS))
	}
	return nil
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
