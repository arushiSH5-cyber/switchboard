package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"strings"
	"unicode"
)

type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
	Name() string
}

// HashEmbedder is a local, dependency-free embedder: hashed word unigrams,
// word bigrams and character trigrams (the "hashing trick"), L2-normalized.
// It captures lexical overlap and small rewordings, not meaning: "How do I
// reset my password?" and "Forgot password, how to change it" score low.
// It exists so the semantic cache works offline and has a measured baseline;
// use an API embedder for real paraphrase matching.
type HashEmbedder struct{ Dims int }

var stop = map[string]bool{"a": true, "an": true, "the": true, "is": true, "are": true, "of": true, "to": true,
	"in": true, "on": true, "for": true, "and": true, "or": true, "it": true, "be": true, "do": true, "does": true,
	"i": true, "my": true, "me": true, "you": true, "your": true, "can": true}

func (h HashEmbedder) Name() string { return fmt.Sprintf("hash-ngram-%d", h.dims()) }

func (h HashEmbedder) dims() int {
	if h.Dims <= 0 {
		return 1024
	}
	return h.Dims
}

func (h HashEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	d := h.dims()
	v := make([]float32, d)
	add := func(feature string, w float32) {
		f := fnv.New64a()
		f.Write([]byte(feature))
		x := f.Sum64()
		sign := float32(1)
		if x>>63 == 1 {
			sign = -1
		}
		v[x%uint64(d)] += sign * w
	}
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
	var content []string
	for _, w := range words {
		if !stop[w] {
			content = append(content, w)
		}
	}
	for i, w := range content {
		add("u:"+w, 1)
		if i > 0 {
			add("b:"+content[i-1]+" "+w, 0.7)
		}
		p := "^" + w + "$"
		for j := 0; j+3 <= len(p); j++ {
			add("c:"+p[j:j+3], 0.3)
		}
	}
	return normalize(v), nil
}

// APIEmbedder calls an OpenAI-compatible /embeddings endpoint (OpenAI, Gemini's
// /openai endpoint, Ollama, vLLM, ...).
type APIEmbedder struct {
	BaseURL string
	APIKey  string
	Model   string
	Client  *http.Client
}

func (a *APIEmbedder) Name() string { return "api:" + a.Model }

func (a *APIEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	body, _ := json.Marshal(map[string]any{"model": a.Model, "input": text})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(a.BaseURL, "/")+"/embeddings", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if a.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+a.APIKey)
	}
	resp, err := a.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("embeddings: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Data []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	if len(out.Data) == 0 {
		return nil, fmt.Errorf("embeddings: empty response")
	}
	return normalize(out.Data[0].Embedding), nil
}
