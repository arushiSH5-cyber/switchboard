// Command mockllm runs a fake OpenAI-compatible LLM for benchmarks and drills.
package main

import (
	"flag"
	"log"
	"net/http"

	"github.com/arushiSH5-cyber/switchboard/internal/mockllm"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9001", "listen address")
	name := flag.String("name", "mock", "name echoed in responses")
	lat := flag.Duration("latency", 0, "time to first byte")
	interval := flag.Duration("token-interval", 0, "delay between streamed tokens")
	tokens := flag.Int("tokens", 16, "completion tokens per response")
	fail := flag.Float64("fail-rate", 0, "fraction of requests that return 500")
	flag.Parse()
	s := mockllm.New(*name)
	s.Latency, s.TokenInterval, s.Tokens, s.FailRate = *lat, *interval, *tokens, *fail
	log.Printf("mockllm %s on %s", *name, *addr)
	log.Fatal((&http.Server{Addr: *addr, Handler: s}).ListenAndServe())
}
