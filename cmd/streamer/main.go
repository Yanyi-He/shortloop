// Command streamer runs the real-time consumers (counters, indexer, joiner/trainer).
// ROLES selects which run in this process, so each can be scaled independently.
package main

import (
	"context"
	"log/slog"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/clients"
	"github.com/Yanyi-He/shortloop/internal/interaction"
	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/internal/platform/rds"
	"github.com/Yanyi-He/shortloop/internal/platform/runner"
	"github.com/Yanyi-He/shortloop/internal/recsys/model"
	"github.com/Yanyi-He/shortloop/internal/recsys/store"
	"github.com/Yanyi-He/shortloop/internal/streamer"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdown := obs.Setup("streamer")
	defer shutdown(context.Background())

	redis := rds.New()
	st := &store.Store{R: redis}
	learner := model.NewLearner(model.DefaultParams())
	s := &streamer.Streamer{
		Store:     st,
		Meta:      &store.MetaCache{Store: st, TTL: 10 * time.Minute, Max: 200_000},
		Counters:  &interaction.Counters{Redis: redis},
		Followers: clients.Interaction("streamer"),
		Learner:   learner,
		Pools:     store.DefaultPoolRules(),
		FanoutMax: int64(config.Int("FANOUT_MAX_FOLLOWERS", 2000)),
		Window:    config.Duration("JOIN_WINDOW", 3*time.Minute),
		Processed: obs.Counter("stream_messages_total", "Messages processed per consumer", "consumer"),
		BatchSize: obs.Histogram("stream_batch_size", "Messages per micro-batch", []float64{1, 10, 50, 100, 250, 500}, "consumer"),
		OnlineAUC: obs.GaugeVec("online_auc", "Rolling progressive-validation AUC per task", "task"),
		Samples:   obs.Counter("training_samples_total", "Joined samples trained on").WithLabelValues(),
	}
	roles := config.List("ROLES", "counters,indexer,joiner")
	if err := mq.EnsureTopics(ctx, config.Int("KAFKA_PARTITIONS", 6)); err != nil {
		slog.Warn("topic check failed", "error", err.Error())
	}
	if slices.Contains(roles, "counters") {
		go streamer.Consume(ctx, "counters", mq.Reader("sl-counters", mq.TopicInteraction), s, s.HandleInteractions)
	}
	if slices.Contains(roles, "indexer") {
		go streamer.Consume(ctx, "indexer", mq.Reader("sl-indexer", mq.TopicLifecycle), s, s.HandleLifecycle)
		categories := config.List("CATEGORIES", "community,life,language,careers")
		runner.Every(ctx, "hot.decay", 10*time.Minute, func(c context.Context) error { return st.DecayHot(c, categories, 0.95) })
	}
	if slices.Contains(roles, "joiner") {
		if err := st.LoadCheckpoint(ctx, learner); err != nil {
			slog.Warn("no usable checkpoint", "error", err.Error())
		}
		// One reader over both topics with the range balancer: equal partition counts and the
		// same key (viewer) put an impression and its events on the same member.
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers: mq.Brokers(), GroupID: "sl-joiner", GroupTopics: []string{mq.TopicImpressions, mq.TopicEvents},
			GroupBalancers: []kafka.GroupBalancer{kafka.RangeGroupBalancer{}}, MinBytes: 1, MaxBytes: 4 << 20,
			MaxWait: 500 * time.Millisecond, CommitInterval: 0,
		})
		go streamer.Consume(ctx, "joiner", reader, s, s.HandleJoin)
		runner.Every(ctx, "join.flush", 5*time.Second, func(context.Context) error {
			s.FlushJoins(time.Now())
			s.ReportAUC()
			return nil
		})
		runner.Every(ctx, "model.publish", config.Duration("MODEL_PUBLISH_EVERY", 30*time.Second), func(c context.Context) error {
			return st.PublishModel(c, learner.Snapshot(uint64(time.Now().UnixMilli())))
		})
		runner.Every(ctx, "model.checkpoint", 5*time.Minute, func(c context.Context) error { return st.SaveCheckpoint(c, learner) })
		runner.Every(ctx, "model.evict", 10*time.Minute, func(context.Context) error {
			learner.Evict(time.Now())
			return nil
		})
	}
	obs.ServeAdmin(ctx, config.String("ADMIN_ADDR", ":9104"), func(c context.Context) error { return redis.Ping(c).Err() })
	slog.Info("streamer running", "roles", roles)
	<-ctx.Done()
	if slices.Contains(roles, "joiner") {
		save, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = st.SaveCheckpoint(save, learner)
		cancel()
	}
}
