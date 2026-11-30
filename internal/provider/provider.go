// Package provider talks to upstream LLM APIs. Every provider accepts and
// returns OpenAI-shaped types, so the rest of the gateway is provider-agnostic.
package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/arushiSH5-cyber/switchboard/internal/openai"
)

type Provider interface {
	Complete(ctx context.Context, req *openai.ChatRequest) (*openai.ChatResponse, error)
	Stream(ctx context.Context, req *openai.ChatRequest) (Stream, error)
}

// Stream yields chunks until io.EOF.
type Stream interface {
	Recv() (*openai.Chunk, error)
	Close() error
}

// Error is an upstream failure. Retryable errors may be retried on another target.
type Error struct {
	Status    int // 0 for transport errors
	Retryable bool
	Message   string
}

func (e *Error) Error() string {
	if e.Status == 0 {
		return "upstream unreachable: " + e.Message
	}
	return fmt.Sprintf("upstream HTTP %d: %s", e.Status, e.Message)
}

func IsRetryable(err error) bool {
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Retryable
	}
	// Context deadline from our own per-attempt timeout is retryable; a
	// cancelled client request is not.
	return errors.Is(err, context.DeadlineExceeded)
}

func classifyStatus(code int) bool {
	switch code {
	case 408, 409, 425, 429, 500, 502, 503, 504, 529:
		return true
	}
	return false
}

// transportErr wraps a network-level failure. These are retryable on another
// target unless the client itself went away.
func transportErr(err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	return &Error{Status: 0, Retryable: true, Message: err.Error()}
}

func readErr(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	msg := strings.TrimSpace(string(b))
	var eb openai.ErrorBody
	if json.Unmarshal(b, &eb) == nil && eb.Error.Message != "" {
		msg = eb.Error.Message
	}
	return &Error{Status: resp.StatusCode, Retryable: classifyStatus(resp.StatusCode), Message: msg}
}

// NewHTTPClient returns a client tuned for many concurrent upstream calls.
func NewHTTPClient(connectTimeout time.Duration) *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          4096,
		MaxIdleConnsPerHost:   1024,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   connectTimeout,
		ResponseHeaderTimeout: 0, // bounded by the per-attempt context instead
		ForceAttemptHTTP2:     true,
	}}
}

// sseReader reads "data: ..." events from a server-sent-events body.
type sseReader struct {
	r    *bufio.Reader
	body io.ReadCloser
}

func newSSEReader(body io.ReadCloser) *sseReader {
	return &sseReader{r: bufio.NewReaderSize(body, 64*1024), body: body}
}

// next returns the event name and data of the next event, or io.EOF.
func (s *sseReader) next() (event string, data []byte, err error) {
	var buf bytes.Buffer
	for {
		line, err := s.r.ReadBytes('\n')
		if len(line) == 0 && err != nil {
			if err == io.EOF && buf.Len() > 0 {
				return event, buf.Bytes(), nil
			}
			return "", nil, err
		}
		line = bytes.TrimRight(line, "\r\n")
		switch {
		case len(line) == 0:
			if buf.Len() > 0 {
				return event, buf.Bytes(), nil
			}
		case bytes.HasPrefix(line, []byte("event:")):
			event = string(bytes.TrimSpace(line[6:]))
		case bytes.HasPrefix(line, []byte("data:")):
			if buf.Len() > 0 {
				buf.WriteByte('\n')
			}
			buf.Write(bytes.TrimPrefix(line[5:], []byte(" ")))
		}
		if err != nil && err != io.EOF {
			return "", nil, err
		}
	}
}
