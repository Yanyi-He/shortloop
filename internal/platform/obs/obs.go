// Package obs wires logs, metrics and traces the same way in every binary.
package obs

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/pkg/connpool"
	"github.com/cloudwego/kitex/pkg/limit"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/stats"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/server"
	"github.com/cloudwego/kitex/transport"
	kprom "github.com/kitex-contrib/monitor-prometheus"
	"github.com/kitex-contrib/obs-opentelemetry/provider"
	ktracing "github.com/kitex-contrib/obs-opentelemetry/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Yanyi-He/shortloop/internal/platform/config"
)

// Registry is the process-wide Prometheus registry.
var Registry = prometheus.NewRegistry()

func init() {
	Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

// Setup configures JSON logs and, when an OTLP endpoint is set, trace export. Call the
// returned function on shutdown to flush spans.
func Setup(service string) func(context.Context) error {
	level := slog.LevelInfo
	if config.Bool("DEBUG", false) {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("service", service))
	endpoint := config.String("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	if endpoint == "" {
		return func(context.Context) error { return nil }
	}
	p := provider.NewOpenTelemetryProvider(
		provider.WithServiceName(service),
		provider.WithExportEndpoint(endpoint),
		provider.WithInsecure(),
		provider.WithEnableMetrics(false), // metrics are scraped by Prometheus
	)
	return p.Shutdown
}

func Counter(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "shortloop", Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

func Gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "shortloop", Name: name, Help: help})
	Registry.MustRegister(g)
	return g
}

func Histogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "shortloop", Name: name, Help: help, Buckets: buckets}, labels)
	Registry.MustRegister(h)
	return h
}

// ServeAdmin exposes /metrics, liveness and readiness on a separate port that is never
// published to the internet.
func ServeAdmin(ctx context.Context, addr string, ready func(context.Context) error) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			check, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := ready(check); err != nil {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("admin server stopped", "error", err.Error())
		}
	}()
}

// KitexServer returns the options every Kitex service uses: TTHeader for metadata
// (trace context), OpenTelemetry spans, Prometheus RPC metrics and graceful shutdown.
func KitexServer(service, addr string) []server.Option {
	tcp, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		slog.Error("invalid listen address", "addr", addr)
		os.Exit(2)
	}
	return []server.Option{
		server.WithServiceAddr(tcp),
		server.WithServerBasicInfo(&rpcinfo.EndpointBasicInfo{ServiceName: service}),
		server.WithMetaHandler(transmeta.ServerTTHeaderHandler),
		server.WithSuite(ktracing.NewServerSuite()),
		server.WithTracer(kprom.NewServerTracer("", "", kprom.WithDisableServer(true), kprom.WithRegistry(Registry))),
		server.WithExitWaitTime(5 * time.Second),
		// Admission control: beyond these limits Kitex rejects immediately (overload error)
		// instead of queueing work it cannot finish within the caller's deadline.
		server.WithLimit(&limit.Option{
			MaxConnections: config.Int("RPC_MAX_CONNECTIONS", 4096),
			MaxQPS:         config.Int("RPC_MAX_QPS", 0),
		}),
	}
}

var (
	clientTracerOnce sync.Once
	sharedTracer     stats.Tracer
)

// clientTracer is shared by every Kitex client in the process: the Prometheus collectors
// it registers may only be registered once.
func clientTracer() stats.Tracer {
	clientTracerOnce.Do(func() {
		sharedTracer = kprom.NewClientTracer("", "", kprom.WithDisableServer(true), kprom.WithRegistry(Registry))
	})
	return sharedTracer
}

// KitexClient returns client options with timeouts and tracing. Retries are left to callers,
// which know whether an operation is idempotent.
func KitexClient(caller, target, hostPorts string) []client.Option {
	return []client.Option{
		client.WithResolver(newTCPResolver(hostPorts)),
		client.WithClientBasicInfo(&rpcinfo.EndpointBasicInfo{ServiceName: caller}),
		client.WithTransportProtocol(transport.TTHeader),
		client.WithMetaHandler(transmeta.ClientTTHeaderHandler),
		client.WithSuite(ktracing.NewClientSuite()),
		client.WithTracer(clientTracer()),
		client.WithRPCTimeout(config.Duration("RPC_TIMEOUT", 3*time.Second)),
		client.WithConnectTimeout(500 * time.Millisecond),
		// Kitex's default long pool keeps 10 idle connections per address. At ~4 concurrent
		// RPCs per feed request that forced a fresh dial (and DNS lookup) on most calls under
		// load, which surfaced as "get connection error: dial/lookup" storms. Keep a warm pool.
		client.WithLongConnection(connpool.IdleConfig{
			MinIdlePerAddress: config.Int("RPC_MIN_IDLE", 8),
			MaxIdlePerAddress: config.Int("RPC_MAX_IDLE", 256),
			MaxIdleGlobal:     4096,
			MaxIdleTimeout:    2 * time.Minute,
		}),
	}
}

func GaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "shortloop", Name: name, Help: help}, labels)
	Registry.MustRegister(g)
	return g
}
