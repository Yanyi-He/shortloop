// Command video runs VideoService: metadata, uploads, processing leases, moderation, playback.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cloudwego/kitex/server"

	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/objstore"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/internal/platform/runner"
	"github.com/Yanyi-He/shortloop/internal/video"
	"github.com/Yanyi-He/shortloop/kitex_gen/video/videoservice"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdown := obs.Setup("video")
	defer shutdown(context.Background())

	conn, err := db.Open(config.MySQLDSN("VIDEO_MYSQL", config.String("VIDEO_DB", "sl_video")), config.Int("DB_POOL", 32))
	if err != nil {
		slog.Error("database", "error", err.Error())
		os.Exit(1)
	}
	if err = db.Migrate(ctx, conn, video.Migrations()); err != nil {
		slog.Error("migrate", "error", err.Error())
		os.Exit(1)
	}
	settings := video.DefaultSettings()
	settings.MaxSourceBytes = int64(config.Int("MAX_SOURCE_MB", 256)) << 20
	settings.MaxActiveUploads = config.Int("MAX_ACTIVE_UPLOADS", 5)
	store := objstore.New(objstore.Config{
		Endpoint: config.String("S3_ENDPOINT", ""), PublicEndpoint: config.String("S3_PUBLIC_ENDPOINT", ""),
		Region: config.String("S3_REGION", "us-east-1"), Bucket: config.String("S3_BUCKET", "shortloop"),
		AccessKey: config.Required("S3_ACCESS_KEY"), SecretKey: config.Required("S3_SECRET_KEY"),
	})
	if config.Bool("S3_CREATE_BUCKET", false) {
		if err := store.EnsureBucket(ctx); err != nil {
			slog.Error("bucket", "error", err.Error())
			os.Exit(1)
		}
	}
	svc := &video.Service{
		DB:      conn,
		Store:   store,
		Cursors: cursor.Signer{Key: []byte(config.Required("CURSOR_SECRET")), MaxAge: time.Hour},
		S:       settings,
	}

	runner.StartOutbox(ctx, "video", conn)
	runner.Every(ctx, "jobs.recover", 15*time.Second, func(c context.Context) error {
		_, err := svc.RecoverJobs(c, 100)
		return err
	})
	obs.ServeAdmin(ctx, config.String("ADMIN_ADDR", ":9101"), func(c context.Context) error { return conn.PingContext(c) })

	srv := videoservice.NewServer(svc, append(obs.KitexServer("video", config.String("LISTEN_ADDR", ":8801")),
		server.WithReadWriteTimeout(10*time.Second))...)
	go func() {
		<-ctx.Done()
		_ = srv.Stop()
	}()
	slog.Info("video service listening")
	if err := srv.Run(); err != nil {
		slog.Error("server stopped", "error", err.Error())
	}
}
