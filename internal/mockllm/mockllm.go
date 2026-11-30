// Package mockllm is an OpenAI-compatible fake LLM server with controllable
// latency and failures. It backs the tests, the overhead benchmark and the
// failover drill, so numbers don't depend on (or pay for) a real provider.
package mockllm

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

type Server struct {
	Name          string
	Latency       time.Duration // time to first byte
	TokenInterval time.Duration // between streamed chunks
	Tokens        int           // completion tokens per response
	FailRate      float64       // fraction of requests answered with HTTP 500
	Down          atomic.Bool   // when set, every request gets 503
	Requests      atomic.Int64
}

func New(name string) *Server { return &Server{Name: name, Tokens: 16} }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/chat/completions" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	s.Requests.Add(1)
	var req struct {
		Model    string `json:"model"`
		Stream   bool   `json:"stream"`
		Messages []struct {
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		StreamOptions *struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":{"message":"bad json","type":"invalid_request_error"}}`, 400)
		return
	}
	if s.Down.Load() {
		http.Error(w, `{"error":{"message":"mock is down","type":"server_error"}}`, 503)
		return
	}
	if s.FailRate > 0 && rand.Float64() < s.FailRate {
		http.Error(w, `{"error":{"message":"injected failure","type":"server_error"}}`, 500)
		return
	}
	if s.Latency > 0 {
		select {
		case <-time.After(s.Latency):
		case <-r.Context().Done():
			return
		}
	}
	promptChars := 0
	for _, m := range req.Messages {
		promptChars += len(m.Content)
	}
	usage := map[string]int{"prompt_tokens": promptChars/4 + 1, "completion_tokens": s.Tokens,
		"total_tokens": promptChars/4 + 1 + s.Tokens}
	id := fmt.Sprintf("mock-%d", s.Requests.Load())
	words := make([]string, s.Tokens)
	for i := range words {
		words[i] = fmt.Sprintf("tok%d", i)
	}
	if !req.Stream {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"id": id, "object": "chat.completion", "created": time.Now().Unix(), "model": req.Model,
			"choices": []any{map[string]any{"index": 0, "finish_reason": "stop",
				"message": map[string]any{"role": "assistant", "content": s.Name + ": " + strings.Join(words, " ")}}},
			"usage": usage,
		})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	fl, _ := w.(http.Flusher)
	send := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Fprintf(w, "data: %s\n\n", b)
		if fl != nil {
			fl.Flush()
		}
	}
	chunk := func(delta map[string]any, finish any) map[string]any {
		return map[string]any{"id": id, "object": "chat.completion.chunk", "created": time.Now().Unix(), "model": req.Model,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
	}
	send(chunk(map[string]any{"role": "assistant", "content": s.Name + ":"}, nil))
	for _, wd := range words {
		if s.TokenInterval > 0 {
			select {
			case <-time.After(s.TokenInterval):
			case <-r.Context().Done():
				return
			}
		}
		send(chunk(map[string]any{"content": " " + wd}, nil))
	}
	send(chunk(map[string]any{}, "stop"))
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		send(map[string]any{"id": id, "object": "chat.completion.chunk", "created": time.Now().Unix(),
			"model": req.Model, "choices": []any{}, "usage": usage})
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
}
