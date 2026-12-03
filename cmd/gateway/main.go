// Command gateway is the public HTTP API (CloudWeGo Hertz).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/golang-jwt/jwt/v5"
	hprom "github.com/hertz-contrib/monitor-prometheus"
	htracing "github.com/hertz-contrib/obs-opentelemetry/tracing"

	"github.com/Yanyi-He/shortloop/internal/clients"
	"github.com/Yanyi-He/shortloop/internal/gateway"
	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/internal/platform/rds"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdown := obs.Setup("gateway")
	defer shutdown(context.Background())

	verifier := &gateway.Verifier{Issuer: config.String("AUTH_ISSUER", "coan"), Audience: config.String("AUTH_AUDIENCE", "shortloop")}
	if secret := config.String("AUTH_HS256_SECRET", ""); secret != "" {
		if len(secret) < 32 {
			slog.Error("AUTH_HS256_SECRET must be at least 32 bytes")
			os.Exit(2)
		}
		verifier.HS256Secret = []byte(secret)
	}
	if pemKey := config.String("AUTH_RS256_PUBLIC_KEY", ""); pemKey != "" {
		key, err := jwt.ParseRSAPublicKeyFromPEM([]byte(pemKey))
		if err != nil {
			slog.Error("AUTH_RS256_PUBLIC_KEY is not a PEM RSA public key")
			os.Exit(2)
		}
		verifier.RS256Key = key
	}
	if verifier.HS256Secret == nil && verifier.RS256Key == nil {
		slog.Error("configure AUTH_HS256_SECRET or AUTH_RS256_PUBLIC_KEY") // fail closed
		os.Exit(2)
	}

	redis := rds.New()
	eventsWriter := mq.Writer(false)
	defer eventsWriter.Close()
	g := &gateway.Gateway{
		Auth: verifier, Limiter: &gateway.Limiter{R: redis}, Redis: redis,
		Video: clients.Video("gateway"), Interaction: clients.Interaction("gateway"), Feed: clients.Feed("gateway"),
		Events: eventsWriter,
		Shed:   obs.Counter("requests_shed_total", "Requests rejected by gateway admission control").WithLabelValues(),
	}
	if n := config.Int("MAX_INFLIGHT", 512); n > 0 {
		g.Inflight = make(chan struct{}, n)
	}
	tracer, tracingCfg := htracing.NewServerTracer()
	h := server.Default(
		server.WithHostPorts(config.String("LISTEN_ADDR", ":8080")),
		server.WithMaxRequestBodySize(512<<10),
		server.WithReadTimeout(10*time.Second),
		server.WithExitWaitTime(5*time.Second),
		server.WithTracer(hprom.NewServerTracer("", "", hprom.WithDisableServer(true), hprom.WithRegistry(obs.Registry))),
		tracer,
	)
	h.Use(htracing.ServerMiddleware(tracingCfg))
	g.Register(h.Group("/v1"))
	obs.ServeAdmin(ctx, config.String("ADMIN_ADDR", ":9100"), func(c context.Context) error { return redis.Ping(c).Err() })
	go func() {
		<-ctx.Done()
		stopCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		_ = h.Shutdown(stopCtx)
	}()
	slog.Info("gateway listening")
	h.Spin()
}
