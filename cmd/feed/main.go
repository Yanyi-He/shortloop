// Command feed runs FeedService: recall, online-model ranking, rerank and impression logging.
package main

import (
	"context"
	"log/slog"
	"os/signal"
	"syscall"
	"time"

	"github.com/Yanyi-He/shortloop/internal/clients"
	"github.com/Yanyi-He/shortloop/internal/feed"
	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/internal/platform/rds"
	"github.com/Yanyi-He/shortloop/internal/recsys/exp"
	"github.com/Yanyi-He/shortloop/internal/recsys/store"
	"github.com/Yanyi-He/shortloop/kitex_gen/feed/feedservice"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdown := obs.Setup("feed")
	defer shutdown(context.Background())

	redis := rds.New()
	impressions := mq.Writer(true)
	defer impressions.Close()
	latency := []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5}
	st := &store.Store{R: redis}
	svc := &feed.Service{
		Store:          st,
		Meta:           &store.MetaCache{Store: st, TTL: 10 * time.Minute, Max: 500_000},
		Video:          clients.Video("feed"),
		Interaction:    clients.Interaction("feed"),
		Impressions:    impressions,
		Cursors:        cursor.Signer{Key: []byte(config.Required("CURSOR_SECRET")), MaxAge: time.Hour},
		Layer:          exp.RankLayer,
		RecallLatency:  obs.Histogram("recall_seconds", "Latency per recall channel", latency, "channel"),
		RecallTimeouts: obs.Counter("recall_timeouts_total", "Recall channels cut off by the 80 ms budget").WithLabelValues(),
		StageLatency:   obs.Histogram("feed_stage_seconds", "Latency per feed stage", latency, "stage"),
	}
	go svc.WatchModel(ctx, 10*time.Second)
	obs.ServeAdmin(ctx, config.String("ADMIN_ADDR", ":9103"), func(c context.Context) error { return redis.Ping(c).Err() })

	srv := feedservice.NewServer(svc, obs.KitexServer("feed", config.String("LISTEN_ADDR", ":8803"))...)
	go func() {
		<-ctx.Done()
		_ = srv.Stop()
	}()
	slog.Info("feed service listening")
	if err := srv.Run(); err != nil {
		slog.Error("server stopped", "error", err.Error())
	}
}
