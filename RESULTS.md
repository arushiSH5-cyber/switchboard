# Results

Every number here was produced by a script in this repo; the raw output is in `results/`.
Nothing is estimated or copied from elsewhere. Where something wasn't measured, it says so.

**Machine:** Apple M4 laptop, 10 cores, macOS 26.6.2, Go 1.27.4. The load generator, the
gateway, the mock provider and Redis all ran **on the same machine**, so they competed for
the same cores. A separate data download was running in the background during the runs.
Load average was recorded before and after the benchmark (`results/bench.jsonl`):
**3.38 before, 11.91 after** (the rise is the benchmark itself).

**Provider:** `cmd/mockllm`, an OpenAI-compatible fake. Using a mock isolates the gateway's
own cost; no paid provider was called for any result below.

## 1. Overhead: what the gateway adds

`scripts/bench.sh`. Closed-loop clients for 15 s after a 2 s warm-up, mock answers instantly
with 32 tokens, unique prompt per request (no cache), in-memory limits.

| Clients | Direct to mock p50 / p99 | Through Switchboard p50 / p99 | **Added p50 / p99** |
|---|---|---|---|
| 1 | 0.043 / 0.135 ms | 0.116 / 0.333 ms | **+0.073 / +0.198 ms** |
| 32 | 0.356 / 2.095 ms | 1.076 / 4.345 ms | **+0.72 / +2.25 ms** |

At 32 clients the added time is mostly CPU contention: three processes share 10 cores.
The gateway's own Prometheus histogram (`switchboard_overhead_seconds`, total time minus
time waiting on the upstream) averaged **0.157 ms** over 997,320 non-streaming requests.

## 2. Throughput

| Setup | Clients | Req/s | p50 | p99 | Errors |
|---|---|---|---|---|---|
| In-memory limits | 256 | **27,764** | 7.7 ms | 32.6 ms | 0 |
| Redis rate limit on every request (Lua token bucket) | 32 | 10,441 | 3.0 ms | 5.1 ms | 0 |
| Redis rate limit on every request | 256 | **9,906** | 25.9 ms | 47.3 ms | 0 |

The Redis round trip per request is the bottleneck in the second setup (one local Redis,
single-threaded). The mock alone served 64,293 req/s at 32 clients, so the mock was not the limit.

## 3. Concurrent streams

Mock streams 50 tokens, one every 100 ms (5.0 s per stream). **2,000 concurrent streaming
clients** for 20 s: **6,000 streams completed, 0 errors**, every stream ended with `[DONE]`.
Stream duration p50 **5,054 ms**, p99 **5,116 ms** (ideal 5,000 ms).

## 4. Resilience drill: kill a provider mid-load

`cmd/drills failover`. Route = primary + fallback, both mocks at 20 ms latency. 64 clients,
5 s healthy, then the primary breaks for 10 s. Breaker: opens after 5 consecutive failures,
5 s cool-down. Per-attempt timeout 2 s.

| Failure | Requests during outage | **Client errors** | Rerouted within | p99 during | Worst request |
|---|---|---|---|---|---|
| Hard down (every request gets 503) | 31,176 | **0** | **14.6 ms** (breaker open) | 22.2 ms | 119.6 ms |
| Black hole (never answers) | 25,064 | **0** | 2,012 ms (breaker open) | 20.5 ms | 2,116 ms |
| Flaky (30% of requests get 500) | 16,872 | **0** | n/a | 117.2 ms | 121.2 ms |

Before the outage p99 was ~23.5 ms in all three runs.

What this shows, honestly:
- **Hard down** is the easy case: errors are instant, the breaker trips in ~15 ms, and only
  0.18% of requests needed a retry.
- **Black hole** is the expensive case: the requests already waiting on the dead provider
  (0.26% of the outage traffic) sat until the 2 s timeout before being retried on the
  fallback. Clients saw no errors, but those requests were slow. A shorter timeout trades
  this against false timeouts on slow-but-healthy responses.
- **Flaky**: retries hid every failure, but 29.9% of requests needed a retry, which costs
  20-100 ms of backoff (p99 117 ms). The breaker counts *consecutive* failures, so at a 30%
  failure rate it rarely stays open. A failure-*rate* breaker would route around this; not built.

## 5. Rate-limit correctness across 50 replicas

`cmd/drills ratelimit`. 50 gateway replicas (separate gateway instances and HTTP servers in one
process) share one Redis. One API key with a 600 requests/min limit (bucket capacity 600,
refill 10/s). 4 clients per replica (200 total) hammered it for 30 s.

The most a correct token bucket can allow is capacity + rate x elapsed = **900.05**.

| Limiter | Allowed | Ceiling | **Off by** | Rejected (429) |
|---|---|---|---|---|
| Shared Redis (Lua script, Redis clock) | **900** | 900.05 | **-0.005%** | 730,432 |
| Per-replica memory (no shared store) | 44,953 | 900.03 | **+4,895%** (~50x) | 2,185,542 |

The second row is the point of the Redis design: without a shared bucket, every replica
grants the full limit on its own.

## 6. Cache

`cmd/drills cache`. Workload: questions from the public **Quora Question Pairs** dataset
(GLUE QQP, `train.tsv`, downloaded from GLUE's official mirror, not committed), replayed in
file order through the real gateway, two questions per pair. Ground truth: questions that
QQP labels as duplicates (followed transitively) count as "the same question". A semantic
hit that served the answer of a question outside that group is a **false hit**. Unlabeled
pairs can also be duplicates, so the false-hit rate is an upper bound. Pricing assumed
$3 / $15 per million input / output tokens; mock answers are 120 tokens.

Embedder: the built-in word/character-overlap hashing embedder (`hash-ngram-1024`). No real
embedding model was used (no API key, no local model on the machine).

**Full run, 10,000 pairs = 20,000 requests**

| Cache | Hit rate | Semantic hits | **False hits among them** | Wrong answers, % of all requests | Spend cut |
|---|---|---|---|---|---|
| Exact only | **3.36%** (672) | 0 | 0 | 0% | 3.35% |
| Exact + semantic at 0.98 | 4.44% | 243 | **49 (20.2%)** | 0.24% | 4.42% |
| Exact + semantic at 0.95 | 4.51% | 257 | **52 (20.2%)** | 0.26% | 4.49% |
| Exact + semantic at 0.90 | 5.70% | 508 | **206 (40.6%)** | 1.03% | 5.70% |
| Exact + semantic at 0.85 | 8.27% | 1,067 | **509 (47.7%)** | 2.54% | 8.27% |
| Exact + semantic at 0.80 | 10.82% | 1,617 | **776 (48.0%)** | 3.88% | 10.82% |

Pair-level similarity on the same 10,000 pairs: median 0.580 for the 3,717 true duplicates vs
0.364 for the 6,283 non-duplicates, so the embedder separates them on average but overlaps
heavily at the top, which is where a cache threshold sits.

**What the false hits look like** (real examples from the run): a question about drug rehab
centers in *Mono County* was answered with the cached answer for *Fresno County* (similarity
0.93); interview tips for *Air Methods* got the answer for *Air Lease* (0.90); credit-card
acceptance in *Israel* got the answer for *Malta* (0.90). One-word entity swaps look almost
identical to a word-overlap embedder.

**Conclusion:** exact caching is safe and saved 3.4% on this workload (QQP has few verbatim
repeats; a real chat log would differ). Semantic caching with a lexical embedder is **not safe**:
even at 0.98 one in five semantic hits gave the wrong answer, and lowering the threshold
buys hit rate only by serving wrong answers (at 0.80, 48% of semantic hits were wrong). That's why the example config
ships with `semantic_threshold: 0` (off). Re-running with a real embedding model
(`embedder` in the config) is the obvious next experiment.

## Tests

25 tests (`go test -race ./...`; 24 without Redis, the 25th runs with `SB_TEST_REDIS` set):
proxying, auth, routing, streaming (incl. usage-chunk handling), failover, breaker skip,
first-token timeout failover, non-retryable errors not retried, request and token rate limits
with true-up, budget hard cap, exact and semantic cache, PII redaction, hot reload keeping
breaker state, Anthropic translation and streaming, Redis bucket under 1,000 concurrent takes.

## Not measured

- Real providers (needs API keys): failover and latency against OpenAI/Anthropic/Gemini.
- Semantic cache with a real embedding model (needs an embeddings API key or a local model).
- Multi-machine runs, Kubernetes, Postgres ledger throughput.
- `pprof` profiling is wired up (`-pprof 127.0.0.1:6060`) but no profile is reported here.
