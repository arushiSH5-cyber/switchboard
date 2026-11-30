package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/arushiSH5-cyber/switchboard/internal/openai"
)

// OpenAICompat speaks the OpenAI Chat Completions API. It also covers every
// OpenAI-compatible server: vLLM, Ollama, LM Studio, Gemini's /openai endpoint.
type OpenAICompat struct {
	BaseURL       string
	APIKey        string
	Client        *http.Client
	UsageInStream bool // send stream_options.include_usage
}

func (p *OpenAICompat) do(ctx context.Context, req *openai.ChatRequest) (*http.Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.BaseURL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	hr.Header.Set("Content-Type", "application/json")
	if p.APIKey != "" {
		hr.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	resp, err := p.Client.Do(hr)
	if err != nil {
		return nil, transportErr(err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, readErr(resp)
	}
	return resp, nil
}

func (p *OpenAICompat) Complete(ctx context.Context, req *openai.ChatRequest) (*openai.ChatResponse, error) {
	r := *req
	r.Stream = false
	r.StreamOptions = nil
	resp, err := p.do(ctx, &r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out openai.ChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, transportErr(err)
	}
	return &out, nil
}

func (p *OpenAICompat) Stream(ctx context.Context, req *openai.ChatRequest) (Stream, error) {
	r := *req
	r.Stream = true
	if p.UsageInStream {
		r.StreamOptions = &struct {
			IncludeUsage bool `json:"include_usage"`
		}{IncludeUsage: true}
	}
	resp, err := p.do(ctx, &r)
	if err != nil {
		return nil, err
	}
	return &openaiStream{sse: newSSEReader(resp.Body)}, nil
}

type openaiStream struct{ sse *sseReader }

func (s *openaiStream) Recv() (*openai.Chunk, error) {
	for {
		_, data, err := s.sse.next()
		if err != nil {
			if err == io.EOF {
				return nil, &Error{Retryable: true, Message: "stream ended without [DONE]"}
			}
			return nil, transportErr(err)
		}
		if string(data) == "[DONE]" {
			return nil, io.EOF
		}
		var c openai.Chunk
		if err := json.Unmarshal(data, &c); err != nil {
			continue // tolerate keep-alive comments / unknown events
		}
		return &c, nil
	}
}

func (s *openaiStream) Close() error { return s.sse.body.Close() }
