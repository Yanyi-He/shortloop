// Command worker consumes processing jobs and transcodes them under fenced leases.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Yanyi-He/shortloop/internal/clients"
	"github.com/Yanyi-He/shortloop/internal/media"
	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/objstore"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdown := obs.Setup("worker")
	defer shutdown(context.Background())

	s3 := objstore.Client(objstore.Config{
		Endpoint: config.String("S3_ENDPOINT", ""), Region: config.String("S3_REGION", "us-east-1"),
		AccessKey: config.Required("S3_ACCESS_KEY"), SecretKey: config.Required("S3_SECRET_KEY"),
	})
	concurrency := config.Int("WORKER_CONCURRENCY", 1)
	if concurrency < 1 || concurrency > 16 {
		slog.Error("WORKER_CONCURRENCY must be 1–16")
		os.Exit(2)
	}
	w := &media.Worker{
		Control: clients.Video("worker"),
		Pipeline: &media.Pipeline{S3: s3, Bucket: config.String("S3_BUCKET", "shortloop"), Scratch: config.String("SCRATCH_DIR", os.TempDir()),
			Run: media.Exec, HEVC: config.Bool("WORKER_HEVC", false), Timeout: config.Duration("JOB_TIMEOUT", 10*time.Minute)},
		Outcomes:       obs.Counter("jobs_total", "Durably reported processing outcomes", "outcome"),
		Duration:       obs.Histogram("job_seconds", "Processing time per attempt", []float64{1, 5, 15, 30, 60, 120, 300, 600}).WithLabelValues(),
		Active:         obs.Gauge("jobs_active", "Attempts in progress"),
		ControlRetries: config.Int("CONTROL_RETRIES", 6),
	}
	obs.ServeAdmin(ctx, config.String("ADMIN_ADDR", ":9105"), nil)
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				reader := mq.Reader(config.String("WORKER_GROUP", "sl-workers"), mq.TopicJobs)
				if err := w.Consume(ctx, reader); err != nil && ctx.Err() == nil {
					slog.Warn("consumer restarting", "error", err.Error())
					time.Sleep(2 * time.Second)
				}
				_ = reader.Close()
			}
		}()
	}
	slog.Info("worker started", "concurrency", concurrency)
	wg.Wait()
}
