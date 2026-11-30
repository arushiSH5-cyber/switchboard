.PHONY: build test test-redis bench drills run mock lint
build:
	go build -o bin/ ./cmd/...
test:
	go test -race ./...
test-redis: ## needs a local redis on 6379
	SB_TEST_REDIS=redis://127.0.0.1:6379/15 go test -race -count=1 ./...
lint:
	gofmt -l . | (! grep .) && go vet ./...
mock: build
	bin/mockllm -addr 127.0.0.1:9001 -latency 50ms -token-interval 20ms
run: build
	bin/switchboard -config examples/switchboard.example.json
bench: ## overhead, throughput and streaming (writes results/bench.jsonl)
	./scripts/bench.sh
drills: build ## failover, 50-replica rate limit, cache replay (QQP must be in data/qqp)
	bin/drills failover
	bin/drills ratelimit
	bin/drills cache
