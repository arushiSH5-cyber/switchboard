#!/usr/bin/env bash
# Overhead / throughput / streaming benchmarks against the mock LLM.
# Everything runs on this one machine (load generator, gateway, mock, Redis),
# so the numbers are a lower bound on what the gateway does on its own box.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${OUT:-results/bench.jsonl}
REDIS=${REDIS:-redis://127.0.0.1:6379/14}
D=${D:-15s}
mkdir -p bin results tmp
go build -o bin/ ./cmd/...
: > "$OUT"
KEYHASH=$(bin/switchboard -hash-key bench-key)
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT

meta() {
  printf '{"label":"machine","cpus":%s,"chip":"%s","os":"%s","go":"%s","load_avg":"%s"}\n' \
    "$(sysctl -n hw.ncpu)" "$(sysctl -n machdep.cpu.brand_string)" "$(sw_vers -productVersion)" \
    "$(go env GOVERSION)" "$(sysctl -n vm.loadavg | tr -d '{}' | xargs)" >> "$OUT"
}

config() { # $1 = redis url or "", $2 = rpm limit
  cat > tmp/bench.json <<JSON
{ "listen": "127.0.0.1:8080", "redis_url": "$1",
  "providers": {"mock": {"type": "openai", "base_url": "http://127.0.0.1:9001/v1"}},
  "routes": {"chat": {"strategy": "ordered", "targets": [{"provider": "mock", "model": "mock-1",
              "input_usd_per_mtok": 3, "output_usd_per_mtok": 15}]}},
  "tenants": [{"name": "bench", "team": "bench", "keys_sha256": ["$KEYHASH"],
               "requests_per_minute": $2, "tokens_per_minute": 0}] }
JSON
}

start_gw() {
  bin/switchboard -config tmp/bench.json 2> tmp/gw.log & GW=$!; pids+=($GW)
  for _ in $(seq 50); do curl -sf http://127.0.0.1:8080/healthz >/dev/null && return; sleep 0.1; done
  echo "gateway did not start"; cat tmp/gw.log; exit 1
}
stop_gw() { kill "$GW"; wait "$GW" 2>/dev/null || true; }

meta
bin/mockllm -addr 127.0.0.1:9001 -tokens 32 2>/dev/null & pids+=($!)
sleep 0.5

echo "== overhead: direct to mock vs through the gateway (in-memory limits)"
config "" 0; start_gw
for c in 1 32; do
  bin/sbbench -url http://127.0.0.1:9001/v1/chat/completions -model mock-1 -c $c -d $D -label "direct c=$c" | tee -a "$OUT"
  bin/sbbench -key bench-key -c $c -d $D -label "gateway c=$c" | tee -a "$OUT"
done
echo "== throughput, in-memory limits"
bin/sbbench -key bench-key -c 256 -d $D -label "gateway c=256 memory-limits" | tee -a "$OUT"
curl -s http://127.0.0.1:8080/metrics | grep -E '^switchboard_overhead_seconds_(sum|count)' | tee tmp/overhead_mem.txt
stop_gw

echo "== throughput with Redis rate limiting on every request"
redis-cli -u "$REDIS" flushdb >/dev/null
config "$REDIS" 100000000; start_gw
bin/sbbench -key bench-key -c 32 -d $D -label "gateway c=32 redis-limits" | tee -a "$OUT"
bin/sbbench -key bench-key -c 256 -d $D -label "gateway c=256 redis-limits" | tee -a "$OUT"
stop_gw

echo "== concurrent streams: 50 tokens at 100 ms each (5 s per stream)"
kill "${pids[0]}"; wait "${pids[0]}" 2>/dev/null || true
bin/mockllm -addr 127.0.0.1:9001 -tokens 50 -token-interval 100ms 2>/dev/null & pids[0]=$!
sleep 0.5
config "" 0; start_gw
bin/sbbench -key bench-key -stream -c ${STREAMS:-2000} -d 20s -warmup 6s -label "gateway streams c=${STREAMS:-2000}" | tee -a "$OUT"
stop_gw
meta
echo "results in $OUT"
