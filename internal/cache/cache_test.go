package cache

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arushiSH5-cyber/switchboard/internal/openai"
)

func req(t *testing.T, s string) *openai.ChatRequest {
	var r openai.ChatRequest
	if err := json.Unmarshal([]byte(s), &r); err != nil {
		t.Fatal(err)
	}
	return &r
}

func TestExactKey(t *testing.T) {
	a := req(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	b := req(t, `{"model":"m","stream":true,"user":"u1","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`)
	c := req(t, `{"model":"m","seed":7,"messages":[{"role":"user","content":"hi"}]}`)
	if ExactKey("m", a) != ExactKey("m", b) {
		t.Fatal("stream/user/content-shape should not change the key")
	}
	if ExactKey("m", a) == ExactKey("m", c) || ExactKey("m", a) == ExactKey("other", a) {
		t.Fatal("seed or alias must change the key")
	}
	if _, _, ok := SemanticInput("m", req(t, `{"model":"m","messages":[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"}]}`)); ok {
		t.Fatal("multi-turn must not use the semantic cache")
	}
}

func TestSemanticIndex(t *testing.T) {
	e := HashEmbedder{}
	ctx := context.Background()
	s := NewSemantic(2)
	v1, _ := e.Embed(ctx, "How do I reset my password?")
	s.Add("p", v1, "k1", time.Hour)
	v2, _ := e.Embed(ctx, "how do i reset my password")
	if k, sim, ok := s.Lookup("p", v2, 0.9); !ok || k != "k1" {
		t.Fatalf("near duplicate missed (sim %.3f)", sim)
	}
	if _, _, ok := s.Lookup("other", v2, 0.1); ok {
		t.Fatal("partitions leaked")
	}
	v3, _ := e.Embed(ctx, "best pizza in town")
	s.Add("p", v3, "k3", time.Hour)
	s.Add("p", v3, "k4", time.Hour) // capacity 2: evicts k1
	if _, _, ok := s.Lookup("p", v2, 0.9); ok {
		t.Fatal("eviction failed")
	}
}
