// Command interaction runs InteractionService: likes, follows, comments, reports and counters.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Yanyi-He/shortloop/internal/clients"
	"github.com/Yanyi-He/shortloop/internal/interaction"
	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/internal/platform/rds"
	"github.com/Yanyi-He/shortloop/internal/platform/runner"
	"github.com/Yanyi-He/shortloop/kitex_gen/interaction/interactionservice"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdown := obs.Setup("interaction")
	defer shutdown(context.Background())

	conn, err := db.Open(config.MySQLDSN("INTERACTION_MYSQL", config.String("INTERACTION_DB", "sl_interaction")), config.Int("DB_POOL", 32))
	if err != nil {
		slog.Error("database", "error", err.Error())
		os.Exit(1)
	}
	if err = db.Migrate(ctx, conn, interaction.Migrations()); err != nil {
		slog.Error("migrate", "error", err.Error())
		os.Exit(1)
	}
	redis := rds.New()
	counters := &interaction.Counters{Redis: redis, DB: conn}
	svc := &interaction.Service{
		DB: conn, Counters: counters,
		Catalog: clients.VideoCatalog{Client: clients.Video("interaction")},
		Cursors: cursor.Signer{Key: []byte(config.Required("CURSOR_SECRET")), MaxAge: time.Hour},
	}
	runner.StartOutbox(ctx, "interaction", conn)
	runner.Every(ctx, "counters.reconcile", 5*time.Second, func(c context.Context) error {
		_, err := counters.Reconcile(c, 500)
		return err
	})
	obs.ServeAdmin(ctx, config.String("ADMIN_ADDR", ":9102"), func(c context.Context) error { return conn.PingContext(c) })

	srv := interactionservice.NewServer(svc, obs.KitexServer("interaction", config.String("LISTEN_ADDR", ":8802"))...)
	go func() {
		<-ctx.Done()
		_ = srv.Stop()
	}()
	slog.Info("interaction service listening")
	if err := srv.Run(); err != nil {
		slog.Error("server stopped", "error", err.Error())
	}
}
