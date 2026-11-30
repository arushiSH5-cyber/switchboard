package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/arushiSH5-cyber/switchboard/internal/openai"
)

// Anthropic translates OpenAI chat requests to the Anthropic Messages API and back.
// Text conversations, system prompts, stop sequences, sampling params and
// streaming are translated; tool calls are not (requests with tools are rejected).
type Anthropic struct {
	BaseURL string
	APIKey  string
	Client  *http.Client
	Version string
}

const defaultAnthropicMaxTokens = 1024

type anthMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthReq struct {
	Model         string    `json:"model"`
	System        string    `json:"system,omitempty"`
	Messages      []anthMsg `json:"messages"`
	MaxTokens     int       `json:"max_tokens"`
	Temperature   *float64  `json:"temperature,omitempty"`
	TopP          *float64  `json:"top_p,omitempty"`
	StopSequences []string  `json:"stop_sequences,omitempty"`
	Stream        bool      `json:"stream,omitempty"`
}

func toAnthropic(req *openai.ChatRequest, stream bool) (*anthReq, error) {
	if _, ok := req.Extra["tools"]; ok {
		return nil, &Error{Status: 400, Message: "tool calls are not supported by the anthropic adapter; route this model to an OpenAI-compatible target"}
	}
	out := &anthReq{Model: req.Model, Temperature: req.Temperature, TopP: req.TopP, Stream: stream, MaxTokens: defaultAnthropicMaxTokens}
	if req.MaxTokens != nil {
		out.MaxTokens = *req.MaxTokens
	}
	var sys []string
	for _, m := range req.Messages {
		switch m.Role {
		case "system", "developer":
			sys = append(sys, m.Text())
		case "user", "assistant":
			// Anthropic requires alternating roles: merge consecutive same-role turns.
			if n := len(out.Messages); n > 0 && out.Messages[n-1].Role == m.Role {
				out.Messages[n-1].Content += "\n\n" + m.Text()
				continue
			}
			out.Messages = append(out.Messages, anthMsg{Role: m.Role, Content: m.Text()})
		default:
			return nil, &Error{Status: 400, Message: fmt.Sprintf("role %q is not supported by the anthropic adapter", m.Role)}
		}
	}
	out.System = strings.Join(sys, "\n\n")
	if len(req.Stop) > 0 {
		var one string
		if json.Unmarshal(req.Stop, &one) == nil {
			out.StopSequences = []string{one}
		} else {
			json.Unmarshal(req.Stop, &out.StopSequences)
		}
	}
	return out, nil
}

func mapStop(r string) string {
	switch r {
	case "max_tokens":
		return "length"
	case "", "end_turn", "stop_sequence":
		return "stop"
	}
	return r
}

func (p *Anthropic) do(ctx context.Context, body *anthReq) (*http.Response, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.BaseURL, "/")+"/v1/messages", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set("x-api-key", p.APIKey)
	v := p.Version
	if v == "" {
		v = "2023-06-01"
	}
	hr.Header.Set("anthropic-version", v)
	resp, err := p.Client.Do(hr)
	if err != nil {
		return nil, transportErr(err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, readAnthropicErr(resp)
	}
	return resp, nil
}

func readAnthropicErr(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var e struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	msg := strings.TrimSpace(string(b))
	if json.Unmarshal(b, &e) == nil && e.Error.Message != "" {
		msg = e.Error.Message
	}
	return &Error{Status: resp.StatusCode, Retryable: classifyStatus(resp.StatusCode), Message: msg}
}

func (p *Anthropic) Complete(ctx context.Context, req *openai.ChatRequest) (*openai.ChatResponse, error) {
	body, err := toAnthropic(req, false)
	if err != nil {
		return nil, err
	}
	resp, err := p.do(ctx, body)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var ar struct {
		ID         string `json:"id"`
		Model      string `json:"model"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ar); err != nil {
		return nil, transportErr(err)
	}
	var text strings.Builder
	for _, c := range ar.Content {
		if c.Type == "text" {
			text.WriteString(c.Text)
		}
	}
	msg := openai.Message{Role: "assistant"}
	msg.SetText(text.String())
	return &openai.ChatResponse{
		ID: ar.ID, Object: "chat.completion", Created: time.Now().Unix(), Model: ar.Model,
		Choices: []openai.Choice{{Index: 0, Message: msg, FinishReason: mapStop(ar.StopReason)}},
		Usage: &openai.Usage{PromptTokens: ar.Usage.InputTokens, CompletionTokens: ar.Usage.OutputTokens,
			TotalTokens: ar.Usage.InputTokens + ar.Usage.OutputTokens},
	}, nil
}

func (p *Anthropic) Stream(ctx context.Context, req *openai.ChatRequest) (Stream, error) {
	body, err := toAnthropic(req, true)
	if err != nil {
		return nil, err
	}
	resp, err := p.do(ctx, body)
	if err != nil {
		return nil, err
	}
	return &anthStream{sse: newSSEReader(resp.Body), created: time.Now().Unix()}, nil
}

type anthStream struct {
	sse     *sseReader
	id      string
	model   string
	created int64
	inTok   int
	done    bool
}

func (s *anthStream) chunk(d openai.Delta, finish *string, usage *openai.Usage) *openai.Chunk {
	return &openai.Chunk{ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []openai.ChunkChoice{{Index: 0, Delta: d, FinishReason: finish}}, Usage: usage}
}

func (s *anthStream) Recv() (*openai.Chunk, error) {
	if s.done {
		return nil, io.EOF
	}
	for {
		_, data, err := s.sse.next()
		if err != nil {
			if err == io.EOF {
				return nil, &Error{Retryable: true, Message: "stream ended before message_stop"}
			}
			return nil, transportErr(err)
		}
		var ev struct {
			Type    string `json:"type"`
			Message struct {
				ID    string `json:"id"`
				Model string `json:"model"`
				Usage struct {
					InputTokens int `json:"input_tokens"`
				} `json:"usage"`
			} `json:"message"`
			Delta struct {
				Type       string `json:"type"`
				Text       string `json:"text"`
				StopReason string `json:"stop_reason"`
			} `json:"delta"`
			Usage struct {
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(data, &ev); err != nil {
			continue
		}
		switch ev.Type {
		case "message_start":
			s.id, s.model, s.inTok = ev.Message.ID, ev.Message.Model, ev.Message.Usage.InputTokens
			return s.chunk(openai.Delta{Role: "assistant"}, nil, nil), nil
		case "content_block_delta":
			if ev.Delta.Type == "text_delta" && ev.Delta.Text != "" {
				return s.chunk(openai.Delta{Content: ev.Delta.Text}, nil, nil), nil
			}
		case "message_delta":
			f := mapStop(ev.Delta.StopReason)
			return s.chunk(openai.Delta{}, &f, &openai.Usage{PromptTokens: s.inTok,
				CompletionTokens: ev.Usage.OutputTokens, TotalTokens: s.inTok + ev.Usage.OutputTokens}), nil
		case "message_stop":
			s.done = true
			return nil, io.EOF
		case "error":
			return nil, &Error{Status: 500, Retryable: true, Message: ev.Error.Message}
		}
	}
}

func (s *anthStream) Close() error { return s.sse.body.Close() }
