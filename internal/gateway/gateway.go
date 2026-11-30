// Package gateway is the HTTP front door: auth, limits, budgets, redaction,
// caching, routing with retries and failover, SSE streaming, and accounting.
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/arushiSH5-cyber/switchboard/internal/cache"
	"github.com/arushiSH5-cyber/switchboard/internal/config"
	"github.com/arushiSH5-cyber/switchboard/internal/ledger"
	"github.com/arushiSH5-cyber/switchboard/internal/limit"
	"github.com/arushiSH5-cyber/switchboard/internal/openai"
	"github.com/arushiSH5-cyber/switchboard/internal/provider"
	"github.com/arushiSH5-cyber/switchboard/internal/redact"
	"github.com/arushiSH5-cyber/switchboard/internal/router"
	"github.com/arushiSH5-cyber/switchboard/internal/telemetry"
)

const maxBodyBytes = 8 << 20

// Options are the long-lived dependencies. Everything in config.Config can
// change on reload; these cannot.
type Options struct {
	Log      *slog.Logger
	Metrics  *telemetry.Metrics
	Tracer   trace.Tracer
	Limiter  limit.Limiter
	Budget   limit.Budget
	Store    cache.Store
	Semantic *cache.Semantic
	Ledger   *ledger.Ledger // nil = no usage ledger
	Client   *http.Client
	Getenv   func(string) string // provider key lookup; defaults to os.Getenv
}

type Gateway struct {
	opt Options
	st  atomic.Pointer[state]

	mu      sync.Mutex // serializes reloads
	targets map[string]*router.Target
}

type route struct {
	*router.Route
	cache *config.Cache
}

type state struct {
	cfg      *config.Config
	tenants  map[string]*config.Tenant // by key hash
	admins   map[string]bool
	routes   map[string]*route
	embedder cache.Embedder
}

func New(cfg *config.Config, opt Options) (*Gateway, error) {
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	if opt.Metrics == nil {
		opt.Metrics = telemetry.NewMetrics()
	}
	if opt.Tracer == nil {
		opt.Tracer = otel.Tracer("switchboard")
	}
	if opt.Limiter == nil {
		opt.Limiter = limit.NewMemory()
	}
	if opt.Budget == nil {
		opt.Budget = limit.NewMemoryBudget()
	}
	if opt.Store == nil {
		opt.Store = cache.NewMemoryStore()
	}
	if opt.Semantic == nil {
		opt.Semantic = cache.NewSemantic(0)
	}
	if opt.Client == nil {
		opt.Client = provider.NewHTTPClient(time.Duration(cfg.Timeouts.ConnectMs) * time.Millisecond)
	}
	if opt.Getenv == nil {
		opt.Getenv = os.Getenv
	}
	g := &Gateway{opt: opt, targets: map[string]*router.Target{}}
	g.Apply(cfg)
	return g, nil
}

// Apply swaps in a new config atomically. In-flight requests finish on the
// config they started with. Breakers and latency estimates of unchanged
// upstreams survive the swap.
func (g *Gateway) Apply(cfg *config.Config) {
	g.mu.Lock()
	defer g.mu.Unlock()
	st := &state{cfg: cfg, tenants: map[string]*config.Tenant{}, admins: map[string]bool{}, routes: map[string]*route{}}
	for i := range cfg.Tenants {
		t := &cfg.Tenants[i]
		for _, k := range t.KeysSHA256 {
			st.tenants[k] = t
		}
	}
	for _, k := range cfg.AdminKeys {
		st.admins[k] = true
	}
	provs := map[string]provider.Provider{}
	for name, p := range cfg.Providers {
		key := ""
		if p.APIKeyEnv != "" {
			key = g.opt.Getenv(p.APIKeyEnv)
		}
		switch p.Type {
		case "anthropic":
			provs[name] = &provider.Anthropic{BaseURL: p.BaseURL, APIKey: key, Client: g.opt.Client}
		default:
			provs[name] = &provider.OpenAICompat{BaseURL: p.BaseURL, APIKey: key, Client: g.opt.Client, UsageInStream: p.UsageInStream}
		}
	}
	next := map[string]*router.Target{}
	for alias, rc := range cfg.Routes {
		r := &route{Route: &router.Route{Alias: alias, Strategy: router.Strategy(rc.Strategy)}, cache: rc.Cache}
		for _, tc := range rc.Targets {
			p := cfg.Providers[tc.Provider]
			id := strings.Join([]string{alias, tc.Provider, tc.Model, p.BaseURL}, "|")
			t := &router.Target{Name: tc.Provider, Provider: provs[tc.Provider], Model: tc.Model, Weight: tc.Weight,
				InputUSDPerM: tc.InputUSDPerM, OutputUSDPerM: tc.OutputUSDPerM}
			if old, ok := g.targets[id]; ok {
				t.InheritHealth(old)
			} else {
				t.Breaker = router.NewBreaker(cfg.Breaker.FailureThreshold, time.Duration(cfg.Breaker.CooldownMs)*time.Millisecond)
				gauge := g.opt.Metrics.BreakerState.WithLabelValues(alias, tc.Provider)
				gauge.Set(0)
				t.Breaker.OnChange = func(s router.BreakerState) { gauge.Set(float64(s)) }
			}
			next[id] = t
			r.Targets = append(r.Targets, t)
		}
		st.routes[alias] = r
	}
	g.targets = next
	st.embedder = cache.HashEmbedder{}
	if e := cfg.Embedder; e != nil && e.Provider != "" {
		p := cfg.Providers[e.Provider]
		st.embedder = &cache.APIEmbedder{BaseURL: p.BaseURL, APIKey: g.opt.Getenv(p.APIKeyEnv), Model: e.Model, Client: g.opt.Client}
	}
	g.st.Store(st)
}

// Route exposes a route for tests and drills.
func (g *Gateway) Route(alias string) *router.Route {
	if r := g.st.Load().routes[alias]; r != nil {
		return r.Route
	}
	return nil
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /v1/models", g.models)
	mux.HandleFunc("GET /admin/usage", g.usage)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	mux.Handle("GET /metrics", promhttp.HandlerFor(g.opt.Metrics.Registry, promhttp.HandlerOpts{}))
	return mux
}

func writeErr(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(openai.ErrorBody{Error: openai.ErrorDetail{Message: msg, Type: typ}})
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if k, ok := strings.CutPrefix(h, "Bearer "); ok {
		return strings.TrimSpace(k)
	}
	return r.Header.Get("x-api-key")
}

func newID() string {
	b := make([]byte, 12)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (g *Gateway) models(w http.ResponseWriter, r *http.Request) {
	st := g.st.Load()
	t := st.tenants[config.HashKey(bearer(r))]
	if t == nil {
		writeErr(w, 401, "authentication_error", "invalid API key")
		return
	}
	var data []map[string]any
	for alias := range st.routes {
		if len(t.AllowedRoutes) == 0 || slices.Contains(t.AllowedRoutes, alias) {
			data = append(data, map[string]any{"id": alias, "object": "model", "owned_by": "switchboard"})
		}
	}
	slices.SortFunc(data, func(a, b map[string]any) int { return strings.Compare(a["id"].(string), b["id"].(string)) })
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

func (g *Gateway) usage(w http.ResponseWriter, r *http.Request) {
	st := g.st.Load()
	if !st.admins[config.HashKey(bearer(r))] {
		writeErr(w, 401, "authentication_error", "admin key required")
		return
	}
	if g.opt.Ledger == nil {
		writeErr(w, 501, "not_configured", "usage ledger is off (no database_url)")
		return
	}
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	if hours <= 0 {
		hours = 24
	}
	rows, err := g.opt.Ledger.Summary(r.Context(), r.URL.Query().Get("by"), time.Now().Add(-time.Duration(hours)*time.Hour))
	if err != nil {
		writeErr(w, 500, "server_error", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(rows)
}

// take applies one bucket. Backend errors fail open or closed per config.
func (g *Gateway) take(ctx context.Context, st *state, scope, key string, capacity, perSec, cost float64) (bool, time.Duration, error) {
	d, err := g.opt.Limiter.Take(ctx, key, capacity, perSec, cost)
	if err != nil {
		g.opt.Metrics.LimiterErrors.Inc()
		if st.cfg.FailOpen {
			return true, 0, nil
		}
		return false, 0, err
	}
	if !d.Allowed {
		g.opt.Metrics.RateLimited.WithLabelValues(scope).Inc()
	}
	return d.Allowed, d.RetryAfter, nil
}

type cached struct {
	Resp       *openai.ChatResponse `json:"resp"`
	Provider   string               `json:"provider"`
	CostMicros int64                `json:"cost_micros"`
}

// call is the per-request accounting record.
type call struct {
	id        string
	start     time.Time
	tenant    *config.Tenant
	alias     string
	stream    bool
	cacheMode string
	provider  string
	model     string
	status    int
	in, out   int
	cost      int64
	saved     int64
	attempts  int
	upstream  time.Duration
	redacted  int
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	c := &call{id: newID(), start: time.Now(), cacheMode: "off", provider: "-", model: "-"}
	w.Header().Set("X-Request-Id", c.id)
	st := g.st.Load()
	ctx := r.Context()

	c.tenant = st.tenants[config.HashKey(bearer(r))]
	if c.tenant == nil {
		writeErr(w, 401, "authentication_error", "invalid API key")
		return
	}
	var req openai.ChatRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&req); err != nil {
		writeErr(w, 400, "invalid_request_error", "invalid JSON body: "+err.Error())
		return
	}
	if err := req.Validate(); err != nil {
		writeErr(w, 400, "invalid_request_error", err.Error())
		return
	}
	c.alias, c.stream = req.Model, req.Stream
	rt := st.routes[req.Model]
	if rt == nil {
		writeErr(w, 404, "model_not_found", fmt.Sprintf("model %q is not routed by this gateway", req.Model))
		return
	}
	if len(c.tenant.AllowedRoutes) > 0 && !slices.Contains(c.tenant.AllowedRoutes, req.Model) {
		writeErr(w, 403, "permission_error", fmt.Sprintf("key may not use model %q", req.Model))
		return
	}

	ctx, span := g.opt.Tracer.Start(ctx, "chat "+req.Model, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.request.model", req.Model), attribute.String("switchboard.team", c.tenant.Team)))
	defer span.End()

	// --- limits ---
	reject := func(scope string, wait time.Duration, err error) {
		if err != nil {
			c.status = 503
			writeErr(w, 503, "rate_limiter_unavailable", "rate limiter unavailable")
		} else {
			c.status = 429
			w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
			writeErr(w, 429, "rate_limit_exceeded", scope+" rate limit exceeded")
		}
		g.finish(st, c, span)
	}
	if rps := st.cfg.Global.RequestsPerSecond; rps > 0 {
		if ok, wait, err := g.take(ctx, st, "global", "global", rps, rps, 1); !ok {
			reject("global", wait, err)
			return
		}
	}
	if rpm := c.tenant.RequestsPerMinute; rpm > 0 {
		if ok, wait, err := g.take(ctx, st, "requests", "rpm:"+c.tenant.Name, rpm, rpm/60, 1); !ok {
			reject("requests", wait, err)
			return
		}
	}
	// Reserve estimated tokens now; true up when the real usage is known.
	reserve := 0.0
	tpm := c.tenant.TokensPerMinute
	if tpm > 0 {
		out := 512
		if req.MaxTokens != nil {
			out = *req.MaxTokens
		}
		reserve = min(float64(openai.EstimateTokens(req.PromptText())+out), tpm)
		if ok, wait, err := g.take(ctx, st, "tokens", "tpm:"+c.tenant.Name, tpm, tpm/60, reserve); !ok {
			reject("tokens", wait, err)
			return
		}
	}
	trueUp := func(used int) {
		if tpm > 0 && float64(used) != reserve {
			g.take(context.WithoutCancel(ctx), st, "tokens", "tpm:"+c.tenant.Name, tpm, tpm/60, float64(used)-reserve)
		}
	}

	// --- budget ---
	if c.tenant.DailyBudgetUSD > 0 || c.tenant.SoftBudgetUSD > 0 {
		spent, err := g.opt.Budget.Spent(ctx, c.tenant.Team)
		if err == nil {
			usd := float64(spent) / 1e6
			if c.tenant.DailyBudgetUSD > 0 && usd >= c.tenant.DailyBudgetUSD {
				trueUp(0)
				c.status = 429
				writeErr(w, 429, "budget_exceeded", fmt.Sprintf("team %q reached its daily budget of $%.2f", c.tenant.Team, c.tenant.DailyBudgetUSD))
				g.finish(st, c, span)
				return
			}
			if c.tenant.SoftBudgetUSD > 0 && usd >= c.tenant.SoftBudgetUSD {
				w.Header().Set("X-Switchboard-Budget-Warning", fmt.Sprintf("spent $%.4f of soft budget $%.2f today", usd, c.tenant.SoftBudgetUSD))
			}
		} else {
			g.opt.Metrics.LimiterErrors.Inc()
		}
	}

	// --- PII redaction (before cache keys and before anything leaves) ---
	if c.tenant.RedactPII {
		counts := map[string]int{}
		for i := range req.Messages {
			t := req.Messages[i].Text()
			if red := redact.Text(t, counts); red != t {
				req.Messages[i].SetText(red)
			}
		}
		for label, n := range counts {
			c.redacted += n
			g.opt.Metrics.Redactions.WithLabelValues(label).Add(float64(n))
		}
	}

	// --- cache lookup ---
	var exactKey, part string
	var vec []float32
	if cc := rt.cache; cc != nil {
		c.cacheMode = "miss"
		exactKey = cache.ExactKey(req.Model, &req)
		var hit *cached
		if cc.Exact {
			hit = g.loadCached(ctx, exactKey)
			if hit != nil {
				c.cacheMode = "exact"
			}
		}
		if hit == nil && cc.SemanticThreshold > 0 {
			if p, text, ok := cache.SemanticInput(req.Model, &req); ok {
				if v, err := st.embedder.Embed(ctx, text); err == nil {
					part, vec = p, v
					if k, sim, ok := g.opt.Semantic.Lookup(part, vec, cc.SemanticThreshold); ok {
						if hit = g.loadCached(ctx, k); hit != nil {
							c.cacheMode = "semantic"
							w.Header().Set("X-Switchboard-Cache-Similarity", strconv.FormatFloat(sim, 'f', 4, 64))
						}
					}
				}
			}
		}
		if hit != nil {
			trueUp(0)
			c.provider, c.status, c.saved = hit.Provider, 200, hit.CostMicros
			c.model = hit.Resp.Model
			w.Header().Set("X-Switchboard-Cache", c.cacheMode)
			if req.Stream {
				g.replayStream(w, hit.Resp, wantsUsage(&req))
			} else {
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(hit.Resp)
			}
			g.finish(st, c, span)
			return
		}
		w.Header().Set("X-Switchboard-Cache", "miss")
	}

	// --- upstream with retries and failover ---
	var resp *openai.ChatResponse
	var err error
	if req.Stream {
		resp, err = g.streamUpstream(ctx, st, rt, &req, c, w)
	} else {
		resp, err = g.completeUpstream(ctx, st, rt, &req, c)
	}
	if err != nil {
		trueUp(0)
		if c.status == 0 { // nothing written to the client yet
			status, typ := 502, "upstream_error"
			var pe *provider.Error
			switch {
			case errors.Is(err, errNoTarget):
				status, typ = 503, "no_healthy_upstream"
			case errors.Is(err, context.Canceled):
				status, typ = 499, "client_closed_request"
			case errors.As(err, &pe) && !pe.Retryable && pe.Status >= 400 && pe.Status < 500:
				status = pe.Status
			}
			c.status = status
			if status != 499 {
				writeErr(w, status, typ, err.Error())
			}
		}
		span.SetStatus(codes.Error, err.Error())
		g.finish(st, c, span)
		return
	}
	trueUp(c.in + c.out)
	if c.cost > 0 {
		g.opt.Budget.Add(context.WithoutCancel(ctx), c.tenant.Team, c.cost)
	}
	if cc := rt.cache; cc != nil && resp != nil {
		ttl := time.Duration(cc.TTLSeconds) * time.Second
		if b, err := json.Marshal(cached{Resp: resp, Provider: c.provider, CostMicros: c.cost}); err == nil {
			if g.opt.Store.Set(context.WithoutCancel(ctx), exactKey, b, ttl) == nil && vec != nil {
				g.opt.Semantic.Add(part, vec, exactKey, ttl)
			}
		}
	}
	if !req.Stream {
		w.Header().Set("X-Switchboard-Provider", c.provider)
		w.Header().Set("X-Switchboard-Attempts", strconv.Itoa(c.attempts))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}
	g.finish(st, c, span)
}

func wantsUsage(r *openai.ChatRequest) bool {
	return r.StreamOptions != nil && r.StreamOptions.IncludeUsage
}

func (g *Gateway) loadCached(ctx context.Context, key string) *cached {
	b, ok, err := g.opt.Store.Get(ctx, key)
	if err != nil || !ok {
		return nil
	}
	var c cached
	if json.Unmarshal(b, &c) != nil || c.Resp == nil {
		return nil
	}
	return &c
}

var errNoTarget = errors.New("no healthy upstream for this model (all circuit breakers open)")

// attempt runs fn against targets in candidate order, retrying retryable
// failures on the next target with jittered backoff.
func (g *Gateway) attempt(ctx context.Context, st *state, rt *route, c *call,
	fn func(ctx context.Context, t *router.Target) error) error {
	cands := rt.Candidates(mrand.New(mrand.NewPCG(mrand.Uint64(), mrand.Uint64())))
	maxA := st.cfg.Retry.MaxAttempts
	var lastErr error = errNoTarget
	for slot := 0; c.attempts < maxA && slot < maxA*len(cands); slot++ {
		t := cands[slot%len(cands)]
		if !t.Breaker.Allow() {
			continue
		}
		if c.attempts > 0 {
			lo, hi := st.cfg.Retry.BackoffMinMs, st.cfg.Retry.BackoffMaxMs
			d := time.Duration(lo+mrand.IntN(max(hi-lo, 1))) * time.Millisecond
			t0 := time.Now()
			select {
			case <-time.After(d):
			case <-ctx.Done():
				t.Breaker.Release()
				return ctx.Err()
			}
			c.upstream += time.Since(t0)
		}
		c.attempts++
		t0 := time.Now()
		err := fn(ctx, t)
		dt := time.Since(t0)
		c.upstream += dt
		if err == nil {
			t.Breaker.Success()
			t.ObserveLatency(dt)
			c.provider, c.model = t.Name, t.Model
			if c.attempts > 1 {
				g.opt.Metrics.Failovers.WithLabelValues(rt.Alias).Inc()
			}
			return nil
		}
		if ctx.Err() != nil { // the client went away: not the upstream's fault
			t.Breaker.Release()
			return ctx.Err()
		}
		kind := "fatal"
		if provider.IsRetryable(err) {
			kind = "retryable"
			t.Breaker.Failure()
		} else {
			t.Breaker.Success() // the upstream answered; the request was bad
		}
		g.opt.Metrics.UpstreamErrs.WithLabelValues(t.Name, kind).Inc()
		g.opt.Log.Debug("upstream attempt failed", "id", c.id, "provider", t.Name, "err", err)
		lastErr = err
		if kind == "fatal" {
			return err
		}
	}
	return lastErr
}

func (g *Gateway) completeUpstream(ctx context.Context, st *state, rt *route, req *openai.ChatRequest, c *call) (*openai.ChatResponse, error) {
	var out *openai.ChatResponse
	err := g.attempt(ctx, st, rt, c, func(ctx context.Context, t *router.Target) error {
		up := *req
		up.Model = t.Model
		actx, cancel := context.WithTimeout(ctx, time.Duration(st.cfg.Timeouts.TotalMs)*time.Millisecond)
		defer cancel()
		resp, err := t.Provider.Complete(actx, &up)
		if err != nil {
			if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				return &provider.Error{Retryable: true, Message: "upstream timed out"}
			}
			return err
		}
		out = resp
		if u := resp.Usage; u != nil {
			c.in, c.out = u.PromptTokens, u.CompletionTokens
		} else {
			c.in = openai.EstimateTokens(req.PromptText())
			for _, ch := range resp.Choices {
				c.out += openai.EstimateTokens(ch.Message.Text())
			}
		}
		c.cost = t.CostMicros(c.in, c.out)
		return nil
	})
	if err == nil {
		c.status = 200
	}
	return out, err
}

func sse(w io.Writer, fl http.Flusher, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
		return err
	}
	fl.Flush()
	return nil
}

func sseHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(200)
}

// streamUpstream fails over only before the first chunk reaches the client.
// After that, a broken upstream ends the stream with an error event.
func (g *Gateway) streamUpstream(ctx context.Context, st *state, rt *route, req *openai.ChatRequest, c *call, w http.ResponseWriter) (*openai.ChatResponse, error) {
	fl, ok := w.(http.Flusher)
	if !ok {
		return nil, errors.New("response writer cannot stream")
	}
	var s provider.Stream
	var first *openai.Chunk
	var cancel context.CancelFunc
	var tgt *router.Target
	err := g.attempt(ctx, st, rt, c, func(ctx context.Context, t *router.Target) error {
		up := *req
		up.Model = t.Model
		actx, cncl := context.WithTimeout(ctx, time.Duration(st.cfg.Timeouts.TotalMs)*time.Millisecond)
		fb := time.AfterFunc(time.Duration(st.cfg.Timeouts.FirstByteMs)*time.Millisecond, cncl)
		ps, err := t.Provider.Stream(actx, &up)
		if err == nil {
			first, err = ps.Recv()
			if err != nil {
				ps.Close()
			}
		}
		fb.Stop()
		if err != nil {
			cncl()
			if err == io.EOF {
				return &provider.Error{Retryable: true, Message: "empty stream"}
			}
			if ctx.Err() == nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return &provider.Error{Retryable: true, Message: "no first token before timeout"}
			}
			return err
		}
		s, cancel, tgt = ps, cncl, t
		return nil
	})
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer s.Close()
	ttfb := time.Since(c.start)
	g.opt.Metrics.TTFB.WithLabelValues(rt.Alias, tgt.Name).Observe(ttfb.Seconds())
	w.Header().Set("X-Switchboard-Provider", tgt.Name)
	w.Header().Set("X-Switchboard-Attempts", strconv.Itoa(c.attempts))
	sseHeaders(w)
	c.status = 200

	usageWanted := wantsUsage(req)
	var text strings.Builder
	var usage *openai.Usage
	finish := "stop"
	var id, model string
	var created int64
	chunk := first
	var streamErr error
	clientGone := false
	for {
		if chunk.Usage != nil {
			usage = chunk.Usage
		}
		id, model, created = chunk.ID, chunk.Model, chunk.Created
		for _, ch := range chunk.Choices {
			text.WriteString(ch.Delta.Content)
			if ch.FinishReason != nil {
				finish = *ch.FinishReason
			}
		}
		out := chunk
		if out.Usage != nil && !usageWanted {
			if len(out.Choices) == 0 {
				out = nil
			} else {
				cp := *out
				cp.Usage = nil
				out = &cp
			}
		}
		if out != nil {
			if err := sse(w, fl, out); err != nil {
				streamErr, clientGone = err, true
				break
			}
		}
		chunk, streamErr = s.Recv()
		if streamErr != nil {
			break
		}
	}
	if streamErr == io.EOF {
		streamErr = nil
	}
	if usage != nil {
		c.in, c.out = usage.PromptTokens, usage.CompletionTokens
	} else {
		c.in, c.out = openai.EstimateTokens(req.PromptText()), openai.EstimateTokens(text.String())
	}
	c.cost = tgt.CostMicros(c.in, c.out)
	if streamErr != nil {
		c.status = 499 // the client went away
		if !clientGone && ctx.Err() == nil {
			c.status = 502
			tgt.Breaker.Failure()
			sse(w, fl, openai.ErrorBody{Error: openai.ErrorDetail{Message: "upstream stream broke: " + streamErr.Error(), Type: "upstream_error"}})
		}
		return nil, nil // already reported to the client; cost still counts
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	fl.Flush()
	msg := openai.Message{Role: "assistant"}
	msg.SetText(text.String())
	return &openai.ChatResponse{ID: id, Object: "chat.completion", Created: created, Model: model,
		Choices: []openai.Choice{{Message: msg, FinishReason: finish}},
		Usage:   &openai.Usage{PromptTokens: c.in, CompletionTokens: c.out, TotalTokens: c.in + c.out}}, nil
}

// replayStream serves a cached response as an SSE stream.
func (g *Gateway) replayStream(w http.ResponseWriter, r *openai.ChatResponse, usage bool) {
	fl, ok := w.(http.Flusher)
	if !ok {
		return
	}
	sseHeaders(w)
	mk := func(d openai.Delta, f *string) *openai.Chunk {
		return &openai.Chunk{ID: r.ID, Object: "chat.completion.chunk", Created: r.Created, Model: r.Model,
			Choices: []openai.ChunkChoice{{Delta: d, FinishReason: f}}}
	}
	text, finish := "", "stop"
	if len(r.Choices) > 0 {
		text, finish = r.Choices[0].Message.Text(), r.Choices[0].FinishReason
	}
	sse(w, fl, mk(openai.Delta{Role: "assistant"}, nil))
	sse(w, fl, mk(openai.Delta{Content: text}, nil))
	sse(w, fl, mk(openai.Delta{}, &finish))
	if usage && r.Usage != nil {
		sse(w, fl, &openai.Chunk{ID: r.ID, Object: "chat.completion.chunk", Created: r.Created, Model: r.Model,
			Choices: []openai.ChunkChoice{}, Usage: r.Usage})
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	fl.Flush()
}

func (g *Gateway) finish(st *state, c *call, span trace.Span) {
	m := g.opt.Metrics
	total := time.Since(c.start)
	team := c.tenant.Team
	m.Requests.WithLabelValues(c.alias, c.provider, strconv.Itoa(c.status), c.cacheMode).Inc()
	m.Duration.WithLabelValues(c.alias, c.provider, strconv.FormatBool(c.stream)).Observe(total.Seconds())
	if !c.stream && c.status == 200 && c.attempts > 0 {
		m.Overhead.Observe((total - c.upstream).Seconds())
	}
	if c.in+c.out > 0 && c.cacheMode != "exact" && c.cacheMode != "semantic" {
		m.Tokens.WithLabelValues(team, "input").Add(float64(c.in))
		m.Tokens.WithLabelValues(team, "output").Add(float64(c.out))
		m.CostUSD.WithLabelValues(team).Add(float64(c.cost) / 1e6)
	}
	if c.saved > 0 {
		m.SavedUSD.WithLabelValues(team).Add(float64(c.saved) / 1e6)
	}
	span.SetAttributes(attribute.String("gen_ai.system", c.provider), attribute.String("gen_ai.response.model", c.model),
		attribute.Int("gen_ai.usage.input_tokens", c.in), attribute.Int("gen_ai.usage.output_tokens", c.out),
		attribute.Int("http.response.status_code", c.status), attribute.String("switchboard.cache", c.cacheMode),
		attribute.Int("switchboard.attempts", c.attempts))
	g.opt.Ledger.Write(ledger.Record{TS: c.start, RequestID: c.id, Tenant: c.tenant.Name, Team: team, Route: c.alias,
		Provider: c.provider, Model: c.model, Status: c.status, Cache: c.cacheMode, Stream: c.stream,
		PromptTokens: c.in, CompletionTokens: c.out, CostMicros: c.cost, SavedMicros: c.saved,
		LatencyMs: float64(total.Microseconds()) / 1000, Attempts: c.attempts, Redactions: c.redacted})
}
