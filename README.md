# Switchboard

A self-hostable LLM gateway in Go. Apps send normal OpenAI-style requests to it;
Switchboard handles the rest:

- **Multi-provider routing**: OpenAI and anything OpenAI-compatible (Gemini's
  `/openai` endpoint, vLLM, Ollama), plus Anthropic via a request/response translator.
  Strategies: `ordered` (primary + fallbacks), `weighted`, `lowest_latency`, `lowest_cost`.
- **Failover**: retries with jittered backoff on the next target, per-target circuit
  breakers, first-token timeout for streams (fails over before the first byte reaches the client).
- **Streaming**: SSE passthrough with per-stream token accounting.
- **Rate limits**: token buckets for requests/min **and tokens/min** per key, plus a global
  limit. Redis + a Lua script keeps every replica on one shared bucket (Redis's clock, no skew).
  Token limits reserve an estimate up front and true up to real usage afterwards.
- **Budgets**: $/day per team with a soft warning header and a hard cap.
- **Caching**: exact (hash of the normalized request) and semantic (embedding similarity
  with a threshold, single-turn prompts only, partitioned by system prompt + sampling params).
- **PII redaction**: emails, phone numbers, Luhn-valid card numbers, SSNs, IPs and API keys
  are replaced before anything leaves the network.
- **Observability**: Prometheus metrics (incl. gateway-only overhead), OpenTelemetry spans
  with GenAI attribute names, optional Postgres usage ledger with `/admin/usage` rollups.
- **Hot reload**: edit the config file (or send SIGHUP) and it swaps in atomically. A bad
  config is rejected and the old one keeps serving. Circuit-breaker state survives reloads.
- **Safe config**: client keys are stored only as SHA-256 hashes; provider keys come from
  environment variables named in the config, never from the file.

## Measured results

All numbers come from `scripts/bench.sh` and `cmd/drills`, run on one Apple M4 laptop
(10 cores) with the load generator, gateway, mock provider and Redis on the same machine.
Full details, method and caveats: **[RESULTS.md](RESULTS.md)**.

| What | Result |
|---|---|
| Added latency vs calling the provider directly (1 client) | **+0.07 ms p50, +0.20 ms p99** |
| Throughput, in-memory limits (256 clients) | **27,764 req/s**, 0 errors |
| Throughput, Redis rate limit checked on every request (256 clients) | **9,906 req/s**, 0 errors |
| Concurrent streams held | **2,000** (6,000 five-second streams, 0 errors) |
| Provider hard-down mid-load (64 clients) | **0 errors** in 31,176 requests; rerouted in **15 ms** |
| Provider black-holed mid-load | **0 errors**; 0.26% of requests waited for the 2 s timeout |
| 50 replicas sharing one Redis limit | allowed **900 vs a ceiling of 900.05** (within 0.01%) |
| Same, without Redis (per-replica limits) | **~50× over** the limit (44,953 allowed) |
| Exact cache, 20,000 replayed Quora questions | **3.4%** hit rate, 0 wrong answers |
| Semantic cache, word-overlap embedder, threshold 0.98 | **20%** of semantic hits were wrong answers, so it ships **off** by default |

## Quick start

```bash
make build
make mock                      # terminal 1: fake LLM on :9001
make run                       # terminal 2: gateway on :8080 with examples/switchboard.example.json
KEY=demo-key-change-me         # demo key from the example config  # gitleaks:allow
curl -s localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -d '{"model":"demo","messages":[{"role":"user","content":"hi, my email is a@b.com"}]}'
```

Any OpenAI SDK works by pointing `base_url` at `http://localhost:8080/v1`.

To add a client key, hash it and put the hash in `keys_sha256`:

```bash
bin/switchboard -hash-key "the-new-key"
```

Real providers read their keys from the environment variable named in `api_key_env`
(for example `ANTHROPIC_API_KEY`). Set `redis_url` for shared limits and cache across
replicas, and `database_url` for the usage ledger.

## Endpoints

| Endpoint | What |
|---|---|
| `POST /v1/chat/completions` | OpenAI-compatible, streaming or not |
| `GET /v1/models` | routes this key may use |
| `GET /admin/usage?by=team\|model\|provider\|tenant&hours=24` | spend/latency rollup (admin key, needs Postgres) |
| `GET /metrics` | Prometheus |
| `GET /healthz` | liveness |

Response headers: `X-Switchboard-Provider`, `X-Switchboard-Attempts`, `X-Switchboard-Cache`
(`miss`/`exact`/`semantic`), `X-Switchboard-Budget-Warning`, `X-Request-Id`, `Retry-After` on 429.

## Layout

```
cmd/switchboard   the gateway            internal/gateway   request pipeline
cmd/mockllm       fake provider          internal/router    strategies + circuit breaker
cmd/sbbench       load generator         internal/limit     token buckets (Redis Lua / memory), budgets
cmd/drills        failover, rate-limit,  internal/cache     exact + semantic cache, embedders
                  cache experiments      internal/provider  OpenAI-compatible + Anthropic adapters
scripts/bench.sh  overhead/throughput    internal/redact    PII redaction
results/          raw benchmark output   internal/ledger    Postgres usage ledger
```

## Tests

```bash
make test          # 24 tests, race detector on
make test-redis    # + the concurrent Redis bucket test (needs redis on :6379)
```

CI runs gofmt, vet, the race-enabled tests against a Redis service, a config smoke test, and gitleaks.

## Not built (yet)

Being explicit about the gap between this and the original design:

- No React admin UI, Helm chart, Kubernetes manifests or GoReleaser release. No Docker on the build machine.
- No Qdrant: the semantic index is in-memory brute force per replica (exact cache is in Redis).
- No mid-stream failover: once the first token reaches the client, a broken upstream ends the
  stream with an error event.
- Redaction is pattern-based (no NER), so names and street addresses are not caught.
- The breaker counts consecutive failures, so a provider failing 30% of the time keeps it mostly
  closed (retries still hide the errors, at a latency cost). A failure-rate breaker would fix that.
- The Anthropic adapter translates text chats only; requests with `tools` are rejected for it.
- Not yet run against paid providers (no API keys used); all numbers use the mock provider.
