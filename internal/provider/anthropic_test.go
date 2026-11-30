package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arushiSH5-cyber/switchboard/internal/openai"
)

func TestToAnthropic(t *testing.T) {
	var r openai.ChatRequest
	json.Unmarshal([]byte(`{"model":"m","stop":"END","messages":[{"role":"system","content":"be brief"},
		{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"assistant","content":"c"}]}`), &r)
	a, err := toAnthropic(&r, false)
	if err != nil {
		t.Fatal(err)
	}
	if a.System != "be brief" || len(a.Messages) != 2 || a.Messages[0].Content != "a\n\nb" || a.StopSequences[0] != "END" || a.MaxTokens != 1024 {
		t.Fatalf("%+v", a)
	}
	json.Unmarshal([]byte(`{"model":"m","tools":[],"messages":[{"role":"user","content":"x"}]}`), &r)
	if _, err := toAnthropic(&r, false); err == nil {
		t.Fatal("tools should be rejected")
	}
}

func TestAnthropicStream(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("anthropic-version") == "" || r.URL.Path != "/v1/messages" {
			http.Error(w, "bad", 400)
			return
		}
		io.Copy(io.Discard, r.Body)
		for _, e := range []string{
			`{"type":"message_start","message":{"id":"msg_1","model":"claude-x","usage":{"input_tokens":7}}}`,
			`{"type":"content_block_delta","delta":{"type":"text_delta","text":"Hel"}}`,
			`{"type":"ping"}`,
			`{"type":"content_block_delta","delta":{"type":"text_delta","text":"lo"}}`,
			`{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":2}}`,
			`{"type":"message_stop"}`,
		} {
			fmt.Fprintf(w, "event: x\ndata: %s\n\n", e)
		}
	}))
	defer srv.Close()
	p := &Anthropic{BaseURL: srv.URL, Client: srv.Client()}
	var r openai.ChatRequest
	json.Unmarshal([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`), &r)
	s, err := p.Stream(context.Background(), &r)
	if err != nil {
		t.Fatal(err)
	}
	text, finish := "", ""
	var usage *openai.Usage
	for {
		c, err := s.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		text += c.Choices[0].Delta.Content
		if f := c.Choices[0].FinishReason; f != nil {
			finish, usage = *f, c.Usage
		}
	}
	if text != "Hello" || finish != "length" || usage.TotalTokens != 9 {
		t.Fatalf("text %q finish %q usage %+v", text, finish, usage)
	}
}
