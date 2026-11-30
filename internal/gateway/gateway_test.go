package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arushiSH5-cyber/switchboard/internal/config"
	"github.com/arushiSH5-cyber/switchboard/internal/mockllm"
	"github.com/arushiSH5-cyber/switchboard/internal/router"
)

const testKey = "test-client-key-a"

type rig struct {
	t      *testing.T
	gw     *Gateway
	srv    *httptest.Server
	mocks  map[string]*mockllm.Server
	bodies map[string][]string
	mu     sync.Mutex
}

// newRig starts one mock per name and a gateway whose config is built by mk
// (given the mock base URLs).
func newRig(t *testing.T, names []string, mk func(urls map[string]string) string) *rig {
	t.Helper()
	r := &rig{t: t, mocks: map[string]*mockllm.Server{}, bodies: map[string][]string{}}
	urls := map[string]string{}
	for _, n := range names {
		m := mockllm.New(n)
		r.mocks[n] = m
		name := n
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			b, _ := io.ReadAll(req.Body)
			r.mu.Lock()
			r.bodies[name] = append(r.bodies[name], string(b))
			r.mu.Unlock()
			req.Body = io.NopCloser(bytes.NewReader(b))
			m.ServeHTTP(w, req)
		}))
		t.Cleanup(s.Close)
		urls[n] = s.URL + "/v1"
	}
	cfg, err := config.Parse([]byte(mk(urls)))
	if err != nil {
		t.Fatal(err)
	}
	r.gw, err = New(cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	r.srv = httptest.NewServer(r.gw.Handler())
	t.Cleanup(r.srv.Close)
	return r
}

func basicConfig(urls map[string]string, extraTenant, extraRoute string) string {
	return `{
	  "providers": {"a": {"type": "openai", "base_url": "` + urls["a"] + `"},
	                "b": {"type": "openai", "base_url": "` + urls["b"] + `"}},
	  "routes": {"chat": {"strategy": "ordered", "targets": [
	      {"provider": "a", "model": "model-a", "input_usd_per_mtok": 1, "output_usd_per_mtok": 2},
	      {"provider": "b", "model": "model-b", "input_usd_per_mtok": 1, "output_usd_per_mtok": 2}]}` + extraRoute + `},
	  "retry": {"max_attempts": 3, "backoff_min_ms": 1, "backoff_max_ms": 2},
	  "breaker": {"failure_threshold": 3, "cooldown_ms": 60000},
	  "tenants": [{"name": "app", "team": "team-a", "keys_sha256": ["` + config.HashKey(testKey) + `"]` + extraTenant + `}]
	}`
}

func (r *rig) post(key, body string) *http.Response {
	r.t.Helper()
	req, _ := http.NewRequest("POST", r.srv.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func chatBody(model, text string, stream bool) string {
	b, _ := json.Marshal(map[string]any{"model": model, "stream": stream,
		"messages": []map[string]string{{"role": "user", "content": text}}})
	return string(b)
}

func decode(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestProxyNonStreaming(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string { return basicConfig(u, "", "") })
	resp := r.post(testKey, chatBody("chat", "hello", false))
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if p := resp.Header.Get("X-Switchboard-Provider"); p != "a" {
		t.Fatalf("provider %q", p)
	}
	m := decode(t, resp)
	if m["model"] != "model-a" || m["usage"].(map[string]any)["completion_tokens"].(float64) != 16 {
		t.Fatalf("bad body %v", m)
	}
	// the alias is rewritten to the upstream model id
	if !strings.Contains(r.bodies["a"][0], `"model":"model-a"`) {
		t.Fatalf("upstream got %s", r.bodies["a"][0])
	}
}

func TestAuthAndRouting(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return basicConfig(u, `, "allowed_routes": ["chat"]`, `, "other": {"targets": [{"provider": "a", "model": "x"}]}`)
	})
	if s := r.post("wrong-key", chatBody("chat", "hi", false)).StatusCode; s != 401 {
		t.Fatalf("bad key: %d", s)
	}
	if s := r.post(testKey, chatBody("nope", "hi", false)).StatusCode; s != 404 {
		t.Fatalf("unknown model: %d", s)
	}
	if s := r.post(testKey, chatBody("other", "hi", false)).StatusCode; s != 403 {
		t.Fatalf("forbidden route: %d", s)
	}
	if s := r.post(testKey, `{"model":"chat","messages":[]}`).StatusCode; s != 400 {
		t.Fatalf("empty messages: %d", s)
	}
}

func readSSE(t *testing.T, body io.Reader) (events []string) {
	t.Helper()
	sc := bufio.NewScanner(body)
	for sc.Scan() {
		if d, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
			events = append(events, d)
		}
	}
	return events
}

func TestStreamingPassthrough(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return strings.Replace(basicConfig(u, "", ""), `"type": "openai", "base_url": "`+u["a"]+`"`,
			`"type": "openai", "base_url": "`+u["a"]+`", "usage_in_stream": true`, 1)
	})
	resp := r.post(testKey, chatBody("chat", "hello", true))
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}
	ev := readSSE(t, resp.Body)
	if ev[len(ev)-1] != "[DONE]" {
		t.Fatalf("no [DONE]: %v", ev)
	}
	// 1 role chunk + 16 tokens + finish; usage-only chunk stripped because the client didn't ask
	if len(ev) != 19 {
		t.Fatalf("got %d events", len(ev))
	}
	for _, e := range ev {
		if strings.Contains(e, `"usage"`) {
			t.Fatalf("usage leaked to a client that didn't ask: %s", e)
		}
	}
	// with include_usage the usage chunk is forwarded
	body := `{"model":"chat","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hey"}]}`
	ev = readSSE(t, r.post(testKey, body).Body)
	if !strings.Contains(ev[len(ev)-2], `"completion_tokens":16`) {
		t.Fatalf("usage chunk missing: %v", ev[len(ev)-2])
	}
}

func TestFailoverAndBreaker(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string { return basicConfig(u, "", "") })
	r.mocks["a"].Down.Store(true)
	for i := range 3 {
		resp := r.post(testKey, chatBody("chat", "hi", false))
		if resp.StatusCode != 200 || resp.Header.Get("X-Switchboard-Provider") != "b" {
			t.Fatalf("request %d: %d via %s", i, resp.StatusCode, resp.Header.Get("X-Switchboard-Provider"))
		}
		if a := resp.Header.Get("X-Switchboard-Attempts"); a != "2" {
			t.Fatalf("request %d attempts %s", i, a)
		}
	}
	// threshold (3) reached: the breaker is open, so "a" is skipped entirely
	if st := r.gw.Route("chat").Targets[0].Breaker.State(); st != router.Open {
		t.Fatalf("breaker %v", st)
	}
	before := r.mocks["a"].Requests.Load()
	resp := r.post(testKey, chatBody("chat", "hi", false))
	if resp.Header.Get("X-Switchboard-Attempts") != "1" || r.mocks["a"].Requests.Load() != before {
		t.Fatal("open breaker still sent traffic to a")
	}
}

func TestNonRetryableErrorIsNotRetried(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string { return basicConfig(u, "", "") })
	// Point "a" at a path that answers 404: a client-side error that another
	// target can't fix, so it must come straight back without failover.
	cfg, err := config.Parse([]byte(basicConfig(map[string]string{"a": r.srv.URL + "/nowhere", "b": "http://127.0.0.1:1/v1"}, "", "")))
	if err != nil {
		t.Fatal(err)
	}
	r.gw.Apply(cfg)
	resp := r.post(testKey, chatBody("chat", "hi", false))
	if resp.StatusCode != 404 || resp.Header.Get("X-Switchboard-Attempts") != "" {
		t.Fatalf("got %d", resp.StatusCode)
	}
}

func TestFirstByteTimeoutFailsOverStreaming(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return strings.Replace(basicConfig(u, "", ""), `"retry"`, `"timeouts": {"first_byte_ms": 100}, "retry"`, 1)
	})
	r.mocks["a"].Latency = 2 * time.Second
	t0 := time.Now()
	resp := r.post(testKey, chatBody("chat", "hi", true))
	ev := readSSE(t, resp.Body)
	if resp.Header.Get("X-Switchboard-Provider") != "b" || ev[len(ev)-1] != "[DONE]" {
		t.Fatalf("provider %s events %d", resp.Header.Get("X-Switchboard-Provider"), len(ev))
	}
	if d := time.Since(t0); d > time.Second {
		t.Fatalf("failover took %v", d)
	}
}

func TestRequestRateLimit(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return basicConfig(u, `, "requests_per_minute": 3`, "")
	})
	for i := range 3 {
		if s := r.post(testKey, chatBody("chat", "hi", false)).StatusCode; s != 200 {
			t.Fatalf("req %d: %d", i, s)
		}
	}
	resp := r.post(testKey, chatBody("chat", "hi", false))
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("expected 429 with Retry-After, got %d", resp.StatusCode)
	}
}

func TestTokenRateLimitTrueUp(t *testing.T) {
	// 1000 tokens/min. Each request reserves estimate+max_tokens (~103) and is
	// then trued up to its real usage (2 prompt + 16 completion = 18). Without
	// the true-up only ~9 requests would fit; with it ~55 do.
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return basicConfig(u, `, "tokens_per_minute": 1000`, "")
	})
	body := `{"model":"chat","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`
	ok := 0
	for range 80 {
		if r.post(testKey, body).StatusCode == 200 {
			ok++
		}
	}
	if ok < 45 || ok > 65 {
		t.Fatalf("allowed %d of 80, want about 1000/18 = 55", ok)
	}
}

func TestDailyBudgetHardCap(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		// $100k per Mtok makes one request cost ~$1.8
		s := basicConfig(u, `, "daily_budget_usd": 1, "soft_budget_usd": 0.5`, "")
		return strings.ReplaceAll(s, `"output_usd_per_mtok": 2`, `"output_usd_per_mtok": 100000`)
	})
	if s := r.post(testKey, chatBody("chat", "hi", false)).StatusCode; s != 200 {
		t.Fatalf("first: %d", s)
	}
	resp := r.post(testKey, chatBody("chat", "hi", false))
	m := decode(t, resp)
	if resp.StatusCode != 429 || m["error"].(map[string]any)["type"] != "budget_exceeded" {
		t.Fatalf("expected budget_exceeded, got %d %v", resp.StatusCode, m)
	}
}

func TestExactCache(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return strings.Replace(basicConfig(u, "", ""), `"strategy": "ordered",`, `"strategy": "ordered", "cache": {"exact": true},`, 1)
	})
	first := r.post(testKey, chatBody("chat", "what is 2+2?", false))
	if first.Header.Get("X-Switchboard-Cache") != "miss" {
		t.Fatal("first should miss")
	}
	firstBody := decode(t, first)
	second := r.post(testKey, chatBody("chat", "what is 2+2?", false))
	if second.Header.Get("X-Switchboard-Cache") != "exact" {
		t.Fatalf("second: %q", second.Header.Get("X-Switchboard-Cache"))
	}
	if b := decode(t, second); b["id"] != firstBody["id"] {
		t.Fatal("cached body differs")
	}
	// a streamed request is served from the same entry
	s := r.post(testKey, chatBody("chat", "what is 2+2?", true))
	ev := readSSE(t, s.Body)
	if s.Header.Get("X-Switchboard-Cache") != "exact" || ev[len(ev)-1] != "[DONE]" {
		t.Fatal("stream from cache failed")
	}
	if n := r.mocks["a"].Requests.Load(); n != 1 {
		t.Fatalf("upstream called %d times", n)
	}
	// different sampling params must not share an entry
	if r.post(testKey, `{"model":"chat","temperature":0.9,"messages":[{"role":"user","content":"what is 2+2?"}]}`).Header.Get("X-Switchboard-Cache") != "miss" {
		t.Fatal("temperature change hit the cache")
	}
}

func TestSemanticCache(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string {
		return strings.Replace(basicConfig(u, "", ""), `"strategy": "ordered",`,
			`"strategy": "ordered", "cache": {"exact": true, "semantic_threshold": 0.8},`, 1)
	})
	r.post(testKey, chatBody("chat", "What is the capital city of France?", false))
	near := r.post(testKey, chatBody("chat", "what is the capital city of france", false))
	if near.Header.Get("X-Switchboard-Cache") != "semantic" {
		t.Fatalf("near-duplicate: %q", near.Header.Get("X-Switchboard-Cache"))
	}
	far := r.post(testKey, chatBody("chat", "How do I bake sourdough bread?", false))
	if far.Header.Get("X-Switchboard-Cache") != "miss" {
		t.Fatal("unrelated prompt hit the semantic cache")
	}
}

func TestPIIRedaction(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string { return basicConfig(u, `, "redact_pii": true`, "") })
	r.post(testKey, chatBody("chat", "mail jane.doe@example.com or call 408-555-0199, card 4111 1111 1111 1111", false))
	got := r.bodies["a"][0]
	for _, leak := range []string{"jane.doe@example.com", "408-555-0199", "4111 1111"} {
		if strings.Contains(got, leak) {
			t.Fatalf("%q reached the upstream: %s", leak, got)
		}
	}
	for _, tag := range []string{"[EMAIL]", "[PHONE]", "[CARD]"} {
		if !strings.Contains(got, tag) {
			t.Fatalf("missing %s in %s", tag, got)
		}
	}
}

func TestHotReloadKeepsBreakerState(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string { return basicConfig(u, "", "") })
	r.mocks["a"].Down.Store(true)
	for range 3 {
		r.post(testKey, chatBody("chat", "hi", false))
	}
	old := r.gw.Route("chat").Targets[0].Breaker
	// reload with an extra route and a new key; the "a" target is unchanged
	cfg := *r.gw.st.Load().cfg
	cfg.Routes = map[string]config.Route{"chat": cfg.Routes["chat"], "new": {Strategy: "ordered", Targets: cfg.Routes["chat"].Targets[1:]}}
	cfg.Tenants = append([]config.Tenant{}, cfg.Tenants...)
	cfg.Tenants = append(cfg.Tenants, config.Tenant{Name: "late", Team: "t", KeysSHA256: []string{config.HashKey("late-key")}})
	r.gw.Apply(&cfg)
	if r.gw.Route("chat").Targets[0].Breaker != old || old.State() != router.Open {
		t.Fatal("breaker state lost on reload")
	}
	if s := r.post("late-key", chatBody("new", "hi", false)).StatusCode; s != 200 {
		t.Fatalf("new tenant/route after reload: %d", s)
	}
}

func TestModelsList(t *testing.T) {
	r := newRig(t, []string{"a", "b"}, func(u map[string]string) string { return basicConfig(u, "", "") })
	req, _ := http.NewRequest("GET", r.srv.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+testKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	m := decode(t, resp)
	if len(m["data"].([]any)) != 1 {
		t.Fatalf("%v", m)
	}
}
