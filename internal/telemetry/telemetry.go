// Package telemetry holds Prometheus metrics and OpenTelemetry tracing setup.
// Spans follow the OpenTelemetry GenAI semantic conventions (gen_ai.*).
package telemetry

import (
	"context"
	"os"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

type Metrics struct {
	Registry      *prometheus.Registry
	Requests      *prometheus.CounterVec   // route, provider, status, cache
	Duration      *prometheus.HistogramVec // route, provider, stream
	Overhead      prometheus.Histogram     // gateway time excluding upstream
	TTFB          *prometheus.HistogramVec // route, provider (streaming)
	Tokens        *prometheus.CounterVec   // team, type
	CostUSD       *prometheus.CounterVec   // team
	SavedUSD      *prometheus.CounterVec   // team
	RateLimited   *prometheus.CounterVec   // scope
	Failovers     *prometheus.CounterVec   // route
	UpstreamErrs  *prometheus.CounterVec   // provider, kind
	BreakerState  *prometheus.GaugeVec     // route, provider
	Redactions    *prometheus.CounterVec   // label
	LimiterErrors prometheus.Counter
}

func NewMetrics() *Metrics {
	r := prometheus.NewRegistry()
	buckets := []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}
	m := &Metrics{
		Registry: r,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_requests_total",
			Help: "Chat completion requests."}, []string{"route", "provider", "status", "cache"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "switchboard_request_duration_seconds",
			Help: "End-to-end request latency.", Buckets: buckets}, []string{"route", "provider", "stream"}),
		Overhead: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "switchboard_overhead_seconds",
			Help:    "Time spent in the gateway itself (total minus upstream), non-streaming requests.",
			Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1}}),
		TTFB: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "switchboard_time_to_first_token_seconds",
			Help: "Streaming time to first chunk.", Buckets: buckets}, []string{"route", "provider"}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_tokens_total",
			Help: "Tokens by team and type."}, []string{"team", "type"}),
		CostUSD: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_cost_usd_total",
			Help: "Provider spend."}, []string{"team"}),
		SavedUSD: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_cache_saved_usd_total",
			Help: "Spend avoided by cache hits."}, []string{"team"}),
		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_rate_limited_total",
			Help: "Requests rejected by limits."}, []string{"scope"}),
		Failovers: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_failovers_total",
			Help: "Requests that succeeded on a non-first target."}, []string{"route"}),
		UpstreamErrs: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_upstream_errors_total",
			Help: "Upstream failures."}, []string{"provider", "kind"}),
		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "switchboard_breaker_state",
			Help: "0=closed 1=open 2=half-open."}, []string{"route", "provider"}),
		Redactions: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "switchboard_pii_redactions_total",
			Help: "PII matches redacted from prompts."}, []string{"label"}),
		LimiterErrors: prometheus.NewCounter(prometheus.CounterOpts{Name: "switchboard_limiter_errors_total",
			Help: "Rate limiter backend errors."}),
	}
	r.MustRegister(m.Requests, m.Duration, m.Overhead, m.TTFB, m.Tokens, m.CostUSD, m.SavedUSD, m.RateLimited,
		m.Failovers, m.UpstreamErrs, m.BreakerState, m.Redactions, m.LimiterErrors,
		prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return m
}

// InitTracing exports spans over OTLP/HTTP when OTEL_EXPORTER_OTLP_ENDPOINT is
// set; otherwise tracing is a no-op.
func InitTracing(ctx context.Context) (trace.Tracer, func(context.Context) error, error) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return otel.Tracer("switchboard"), func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(resource.NewSchemaless(semconv.ServiceName("switchboard"))),
	)
	otel.SetTracerProvider(tp)
	return tp.Tracer("switchboard"), tp.Shutdown, nil
}
