// Command drills runs the resilience, rate-limit and cache experiments. Each
// drill starts real HTTP servers on loopback (mock providers and gateways) in
// this process and writes a JSON result to results/.
//
//	go run ./cmd/drills failover
//	go run ./cmd/drills ratelimit -redis redis://127.0.0.1:6379/14
//	go run ./cmd/drills cache -qqp data/qqp/QQP/train.tsv
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/arushiSH5-cyber/switchboard/internal/cache"
	"github.com/arushiSH5-cyber/switchboard/internal/config"
	"github.com/arushiSH5-cyber/switchboard/internal/gateway"
	"github.com/arushiSH5-cyber/switchboard/internal/limit"
	"github.com/arushiSH5-cyber/switchboard/internal/mockllm"
	"github.com/arushiSH5-cyber/switchboard/internal/router"
	"github.com/arushiSH5-cyber/switchboard/internal/telemetry"
)

const key = "drill-key"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: drills failover|ratelimit|cache [flags]")
	}
	cmd, args := os.Args[1], os.Args[2:]
	os.MkdirAll("results", 0o755)
	var res any
	switch cmd {
	case "failover":
		res = failover(args)
	case "ratelimit":
		res = ratelimit(args)
	case "cache":
		res = cacheDrill(args)
	default:
		log.Fatalf("unknown drill %q", cmd)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	os.WriteFile("results/"+cmd+".json", append(b, '\n'), 0o644)
	fmt.Println(string(b))
}

func cfgJSON(urls []string, extra string, tenant string) *config.Config {
	var provs, targets []string
	for i, u := range urls {
		provs = append(provs, fmt.Sprintf(`"p%d": {"type": "openai", "base_url": "%s/v1"}`, i, u))
		targets = append(targets, fmt.Sprintf(`{"provider": "p%d", "model": "m%d", "input_usd_per_mtok": 3, "output_usd_per_mtok": 15}`, i, i))
	}
	s := `{"providers": {` + strings.Join(provs, ",") + `},
	  "routes": {"chat": {"strategy": "ordered", "targets": [` + strings.Join(targets, ",") + `]` + extra + `}},
	  "tenants": [{"name": "drill", "team": "drill", "keys_sha256": ["` + config.HashKey(key) + `"]` + tenant + `}]}`
	return mustParse(s)
}

func mustParse(s string) *config.Config {
	c, err := config.Parse([]byte(s))
	if err != nil {
		log.Fatal(err)
	}
	return c
}

func post(client *http.Client, url, body string) (status int, hdr http.Header, err error) {
	req, _ := http.NewRequest("POST", url+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, resp.Header, nil
}

func body(prompt string) string {
	b, _ := json.Marshal(map[string]any{"model": "chat", "messages": []map[string]string{{"role": "user", "content": prompt}}})
	return string(b)
}

func pct(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	return s[min(len(s)-1, int(p*float64(len(s))))]
}

// ---------------------------------------------------------------- failover

type sample struct {
	at       time.Duration // since start
	status   int
	provider string
	attempts int
	latMs    float64
}

// failover kills the primary provider mid-load in three ways (hard down with
// 503s, black hole that never answers, and 30% flaky 500s) and measures what
// clients saw.
func failover(args []string) any {
	fs := flag.NewFlagSet("failover", flag.ExitOnError)
	conc := fs.Int("c", 64, "concurrent clients")
	pre := fs.Duration("before", 5*time.Second, "healthy period")
	during := fs.Duration("during", 10*time.Second, "outage period")
	fs.Parse(args)

	out := map[string]any{"concurrency": *conc, "healthy_s": pre.Seconds(), "outage_s": during.Seconds(),
		"mock_latency_ms": 20, "breaker": map[string]any{"failure_threshold": 5, "cooldown_ms": 5000},
		"total_timeout_ms": 2000}
	for _, mode := range []string{"down_503", "blackhole", "flaky_30pct"} {
		a, b := mockllm.New("primary"), mockllm.New("secondary")
		a.Latency, b.Latency = 20*time.Millisecond, 20*time.Millisecond
		sa, sb := httptest.NewServer(a), httptest.NewServer(b)
		cfg := cfgJSON([]string{sa.URL, sb.URL}, "", "")
		cfg.Timeouts.TotalMs = 2000
		gw, _ := gateway.New(cfg, gateway.Options{Log: quiet, Metrics: telemetry.NewMetrics()})
		gs := httptest.NewServer(gw.Handler())
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *conc * 2}, Timeout: 30 * time.Second}

		var mu sync.Mutex
		var samples []sample
		start := time.Now()
		stop := start.Add(*pre + *during)
		var killAt time.Time
		var breakerOpenAt atomic.Int64
		primary := gw.Route("chat").Targets[0]
		go func() {
			time.Sleep(*pre)
			mu.Lock()
			killAt = time.Now()
			mu.Unlock()
			switch mode {
			case "down_503":
				a.Down.Store(true)
			case "blackhole":
				a.Latency = time.Hour
			case "flaky_30pct":
				a.FailRate = 0.3
			}
			for time.Now().Before(stop) {
				if primary.Breaker.State() == router.Open && breakerOpenAt.Load() == 0 {
					breakerOpenAt.Store(int64(time.Since(killAt)))
				}
				time.Sleep(200 * time.Microsecond)
			}
		}()
		var wg sync.WaitGroup
		for w := range *conc {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; time.Now().Before(stop); i++ {
					t0 := time.Now()
					st, h, err := post(client, gs.URL, body(fmt.Sprintf("w%d r%d", w, i)))
					s := sample{at: t0.Sub(start), status: st, latMs: float64(time.Since(t0).Microseconds()) / 1000}
					if err == nil {
						s.provider = h.Get("X-Switchboard-Provider")
						s.attempts, _ = strconv.Atoi(h.Get("X-Switchboard-Attempts"))
					}
					mu.Lock()
					samples = append(samples, s)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		killed := killAt.Sub(start)
		var before, after []float64
		var nAfter, errAfter, retried, firstSecondary int64 = 0, 0, 0, -1
		var errBefore int64
		for _, s := range samples {
			if s.at < killed {
				before = append(before, s.latMs)
				if s.status != 200 {
					errBefore++
				}
				continue
			}
			nAfter++
			after = append(after, s.latMs)
			if s.status != 200 {
				errAfter++
			}
			if s.attempts > 1 {
				retried++
			}
			if s.provider == "p1" && firstSecondary < 0 {
				firstSecondary = int64(s.at - killed)
			}
		}
		r := map[string]any{
			"requests_before": len(before), "errors_before": errBefore,
			"requests_during_outage": nAfter, "errors_during_outage": errAfter,
			"error_rate_during_outage_pct": 100 * float64(errAfter) / float64(max(nAfter, 1)),
			"retried_pct_during_outage":    100 * float64(retried) / float64(max(nAfter, 1)),
			"p50_ms_before":                pct(before, .5), "p99_ms_before": pct(before, .99),
			"p50_ms_during": pct(after, .5), "p99_ms_during": pct(after, .99), "max_ms_during": pct(after, 1),
			"first_success_on_secondary_ms": float64(firstSecondary) / 1e6,
		}
		if v := breakerOpenAt.Load(); v > 0 {
			r["breaker_open_after_ms"] = float64(v) / 1e6
		} else {
			r["breaker_open_after_ms"] = nil
		}
		out[mode] = r
		gs.Close()
		sa.Close()
		sb.Close()
		log.Printf("failover %s: %d/%d errors during outage", mode, errAfter, nAfter)
	}
	return out
}

// --------------------------------------------------------------- ratelimit

// ratelimit runs N gateway replicas that share one Redis, hammers one key
// through all of them, and compares allowed requests to the bucket's maximum
// (capacity + rate x elapsed). It repeats with per-process memory limiters to
// show what happens without a shared store.
func ratelimit(args []string) any {
	fs := flag.NewFlagSet("ratelimit", flag.ExitOnError)
	replicas := fs.Int("replicas", 50, "gateway replicas")
	rpm := fs.Float64("rpm", 600, "requests per minute limit (bucket capacity = rpm)")
	dur := fs.Duration("d", 30*time.Second, "duration")
	workers := fs.Int("workers", 4, "client workers per replica")
	redisURL := fs.String("redis", "redis://127.0.0.1:6379/14", "redis url")
	fs.Parse(args)

	mock := httptest.NewServer(mockllm.New("m"))
	defer mock.Close()
	opt, err := redis.ParseURL(*redisURL)
	if err != nil {
		log.Fatal(err)
	}
	opt.PoolSize = 512
	rdb := redis.NewClient(opt)
	defer rdb.Close()
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatal("redis: ", err)
	}

	run := func(shared bool) map[string]any {
		rdb.FlushDB(context.Background())
		var urls []string
		var servers []*httptest.Server
		redisLimiter := limit.NewRedis(rdb)
		for range *replicas {
			cfg := cfgJSON([]string{mock.URL}, "", fmt.Sprintf(`, "requests_per_minute": %g`, *rpm))
			o := gateway.Options{Log: quiet, Metrics: telemetry.NewMetrics()}
			if shared {
				o.Limiter = redisLimiter
			} else {
				o.Limiter = limit.NewMemory()
			}
			gw, _ := gateway.New(cfg, o)
			s := httptest.NewServer(gw.Handler())
			servers = append(servers, s)
			urls = append(urls, s.URL)
		}
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *workers * 2}}
		var allowed, limited, other atomic.Int64
		var first, last atomic.Int64
		start := time.Now()
		stop := start.Add(*dur)
		var wg sync.WaitGroup
		for _, u := range urls {
			for range *workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(stop) {
						t0 := time.Now().UnixNano()
						first.CompareAndSwap(0, t0)
						st, _, err := post(client, u, body("x"))
						switch {
						case err == nil && st == 200:
							allowed.Add(1)
							last.Store(max(last.Load(), time.Now().UnixNano()))
						case st == 429:
							limited.Add(1)
						default:
							other.Add(1)
						}
					}
				}()
			}
		}
		wg.Wait()
		for _, s := range servers {
			s.Close()
		}
		elapsed := time.Duration(last.Load() - first.Load()).Seconds()
		maxAllowed := *rpm + *rpm/60*elapsed
		a := float64(allowed.Load())
		return map[string]any{"allowed": allowed.Load(), "rejected_429": limited.Load(), "other_errors": other.Load(),
			"elapsed_s": elapsed, "theoretical_max": maxAllowed,
			"allowed_vs_max_pct": 100 * (a - maxAllowed) / maxAllowed,
			"offered_rps":        float64(allowed.Load()+limited.Load()) / elapsed}
	}
	res := map[string]any{"replicas": *replicas, "workers_per_replica": *workers, "rpm_limit": *rpm, "duration_s": dur.Seconds()}
	res["shared_redis"] = run(true)
	log.Printf("redis: %v", res["shared_redis"])
	res["per_replica_memory"] = run(false)
	log.Printf("memory: %v", res["per_replica_memory"])
	return res
}

// -------------------------------------------------------------------- cache

type unionFind map[string]string

func (u unionFind) parent(x string) string {
	if p, ok := u[x]; ok {
		return p
	}
	return x
}

func (u unionFind) find(x string) string {
	for u.parent(x) != x {
		u[x] = u.parent(u.parent(x)) // path halving
		x = u[x]
	}
	return x
}

func (u unionFind) union(a, b string) {
	ra, rb := u.find(a), u.find(b)
	if ra != rb {
		u[ra] = rb
	}
}

// cacheDrill replays Quora Question Pairs questions through the gateway in
// file order (q1 then q2 of every pair) with the cache at several settings.
// Ground truth: questions linked by is_duplicate=1 (transitively) are "the
// same question". A semantic hit whose cached question is not in the same
// duplicate cluster is a false hit. Unlabeled pairs can be duplicates too,
// so the false-hit rate is an upper bound.
func cacheDrill(args []string) any {
	fs := flag.NewFlagSet("cache", flag.ExitOnError)
	path := fs.String("qqp", "data/qqp/QQP/train.tsv", "QQP tsv")
	n := fs.Int("pairs", 10000, "pairs to replay (2 requests each)")
	thresholds := fs.String("thresholds", "0.95,0.9,0.85,0.8,0.7", "semantic thresholds")
	fs.Parse(args)

	f, err := os.Open(*path)
	if err != nil {
		log.Fatal(err)
	}
	r := csv.NewReader(f)
	r.Comma, r.LazyQuotes, r.FieldsPerRecord = '\t', true, -1
	rows, err := r.ReadAll()
	f.Close()
	if err != nil {
		log.Fatal(err)
	}
	rows = rows[1:]
	uf := unionFind{}
	type req struct{ qid, text string }
	var stream []req
	for i, row := range rows {
		if len(row) < 6 {
			continue
		}
		if row[5] == "1" {
			uf.union(row[1], row[2])
		}
		if i < *n {
			stream = append(stream, req{row[1], row[3]}, req{row[2], row[4]})
		}
	}

	// Pair-level separability of the hash embedder on the same rows.
	emb := cache.HashEmbedder{}
	ctx := context.Background()
	var dupSims, nonSims []float64
	for _, row := range rows[:*n] {
		if len(row) < 6 {
			continue
		}
		v1, _ := emb.Embed(ctx, row[3])
		v2, _ := emb.Embed(ctx, row[4])
		s := 0.0
		for i := range v1 {
			s += float64(v1[i]) * float64(v2[i])
		}
		if row[5] == "1" {
			dupSims = append(dupSims, s)
		} else {
			nonSims = append(nonSims, s)
		}
	}

	mock := mockllm.New("m")
	mock.Tokens = 120 // a typical short answer
	ms := httptest.NewServer(mock)
	defer ms.Close()

	runOne := func(label, cacheJSON string) map[string]any {
		cfg := cfgJSON([]string{ms.URL}, `, "cache": `+cacheJSON, "")
		met := telemetry.NewMetrics()
		gw, _ := gateway.New(cfg, gateway.Options{Log: quiet, Metrics: met, Semantic: cache.NewSemantic(20000)})
		gs := httptest.NewServer(gw.Handler())
		defer gs.Close()
		client := &http.Client{}
		// map cached response id -> qid that produced it, to judge semantic hits
		owner := map[string]string{}
		ownerText := map[string]string{}
		var examples []map[string]string
		var exact, sem, miss, falseHit, errs int
		var spent, saved float64
		t0 := time.Now()
		for _, q := range stream {
			hreq, _ := http.NewRequest("POST", gs.URL+"/v1/chat/completions", strings.NewReader(body(q.text)))
			hreq.Header.Set("Authorization", "Bearer "+key)
			resp, err := client.Do(hreq)
			if err != nil {
				errs++
				continue
			}
			var cr struct {
				ID    string `json:"id"`
				Usage struct {
					P int `json:"prompt_tokens"`
					C int `json:"completion_tokens"`
				} `json:"usage"`
			}
			err = json.NewDecoder(resp.Body).Decode(&cr)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 {
				errs++
				continue
			}
			cost := (float64(cr.Usage.P)*3 + float64(cr.Usage.C)*15) / 1e6
			switch resp.Header.Get("X-Switchboard-Cache") {
			case "exact":
				exact++
				saved += cost
			case "semantic":
				sem++
				saved += cost
				if o := owner[cr.ID]; uf.find(o) != uf.find(q.qid) {
					falseHit++
					if len(examples) < 5 {
						examples = append(examples, map[string]string{"asked": q.text, "served_answer_for": ownerText[cr.ID],
							"similarity": resp.Header.Get("X-Switchboard-Cache-Similarity")})
					}
				}
			default:
				miss++
				spent += cost
				owner[cr.ID] = q.qid
				ownerText[cr.ID] = q.text
			}
		}
		total := exact + sem + miss
		res := map[string]any{"label": label, "requests": total, "errors": errs,
			"exact_hits": exact, "semantic_hits": sem, "misses": miss,
			"hit_rate_pct":                     100 * float64(exact+sem) / float64(total),
			"semantic_false_hits":              falseHit,
			"semantic_false_hit_pct":           100 * float64(falseHit) / float64(max(sem, 1)),
			"wrong_answer_pct_of_all_requests": 100 * float64(falseHit) / float64(total),
			"spend_usd":                        spent, "saved_usd": saved, "spend_cut_pct": 100 * saved / (spent + saved),
			"wall_s": time.Since(t0).Seconds(), "false_hit_examples": examples}
		log.Printf("cache %s: %v", label, res)
		return res
	}
	out := map[string]any{
		"dataset": "GLUE QQP (Quora Question Pairs) " + *path, "pairs": *n, "requests": len(stream),
		"embedder": emb.Name(),
		"pricing":  "$3 / $15 per million input / output tokens (assumed), mock answers are 120 tokens",
		"pair_similarity": map[string]any{"duplicates": len(dupSims), "non_duplicates": len(nonSims),
			"dup_median": pct(dupSims, .5), "nondup_median": pct(nonSims, .5)},
	}
	var runs []map[string]any
	runs = append(runs, runOne("exact only", `{"exact": true}`))
	for _, t := range strings.Split(*thresholds, ",") {
		runs = append(runs, runOne("exact + semantic @"+t, `{"exact": true, "semantic_threshold": `+t+`}`))
	}
	out["runs"] = runs
	return out
}
