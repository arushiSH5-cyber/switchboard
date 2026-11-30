// Package cache implements the response caches:
//
//   - exact: SHA-256 of the normalized request -> stored response (Redis or memory)
//   - semantic: embedding of a single-turn prompt -> nearest cached prompt with
//     cosine similarity >= threshold, partitioned by route + system prompt +
//     sampling params, so a hit can only come from an otherwise identical request.
package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/arushiSH5-cyber/switchboard/internal/openai"
)

type Store interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
}

type RedisStore struct{ rdb redis.UniversalClient }

func NewRedisStore(rdb redis.UniversalClient) *RedisStore { return &RedisStore{rdb: rdb} }

func (r *RedisStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	b, err := r.rdb.Get(ctx, "sb:cache:"+key).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	return b, err == nil, err
}

func (r *RedisStore) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return r.rdb.Set(ctx, "sb:cache:"+key, val, ttl).Err()
}

type MemoryStore struct {
	mu sync.Mutex
	m  map[string]memEntry
}

type memEntry struct {
	v   []byte
	exp time.Time
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{m: map[string]memEntry{}} }

func (s *MemoryStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	if !ok || time.Now().After(e.exp) {
		delete(s.m, key)
		return nil, false, nil
	}
	return e.v, true, nil
}

func (s *MemoryStore) Set(_ context.Context, key string, val []byte, ttl time.Duration) error {
	s.mu.Lock()
	s.m[key] = memEntry{v: val, exp: time.Now().Add(ttl)}
	s.mu.Unlock()
	return nil
}

func sum(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

type normMsg struct {
	Role  string                     `json:"r"`
	Text  string                     `json:"t"`
	Extra map[string]json.RawMessage `json:"x,omitempty"`
}

type normParams struct {
	Alias       string                     `json:"a"`
	Temperature *float64                   `json:"temp"`
	TopP        *float64                   `json:"top_p"`
	MaxTokens   *int                       `json:"max"`
	Stop        json.RawMessage            `json:"stop"`
	Extra       map[string]json.RawMessage `json:"x"`
}

func params(alias string, r *openai.ChatRequest) normParams {
	return normParams{Alias: alias, Temperature: r.Temperature, TopP: r.TopP, MaxTokens: r.MaxTokens, Stop: r.Stop, Extra: r.Extra}
}

// ExactKey hashes everything that can change the answer. Streaming and the
// end-user id do not, so a streamed and a non-streamed request share entries.
func ExactKey(alias string, r *openai.ChatRequest) string {
	msgs := make([]normMsg, len(r.Messages))
	for i, m := range r.Messages {
		msgs[i] = normMsg{Role: m.Role, Text: m.Text(), Extra: m.Extra}
	}
	return sum(struct {
		P normParams
		M []normMsg
	}{params(alias, r), msgs})
}

// SemanticInput returns the partition key and the text to embed, or ok=false
// when the request isn't a single-turn prompt (multi-turn context makes
// "similar last message" unsafe to treat as the same question).
func SemanticInput(alias string, r *openai.ChatRequest) (partition, text string, ok bool) {
	var system []string
	user := ""
	users := 0
	for _, m := range r.Messages {
		switch m.Role {
		case "system", "developer":
			system = append(system, m.Text())
		case "user":
			users++
			user = m.Text()
		default:
			return "", "", false
		}
		if len(m.Extra) > 0 {
			return "", "", false
		}
	}
	if users != 1 {
		return "", "", false
	}
	return sum(struct {
		P normParams
		S []string
	}{params(alias, r), system}), user, true
}

// Semantic is an in-memory vector index with brute-force cosine search per
// partition. Fine up to tens of thousands of entries per partition; a vector
// DB (Qdrant, pgvector) would replace it beyond that.
type Semantic struct {
	mu       sync.RWMutex
	parts    map[string]*partition
	capacity int
}

type partition struct {
	entries []semEntry
	next    int
}

type semEntry struct {
	vec []float32
	key string
	exp time.Time
}

func NewSemantic(capacityPerPartition int) *Semantic {
	if capacityPerPartition <= 0 {
		capacityPerPartition = 10000
	}
	return &Semantic{parts: map[string]*partition{}, capacity: capacityPerPartition}
}

// Lookup returns the exact-cache key of the most similar live entry.
func (s *Semantic) Lookup(part string, vec []float32, threshold float64) (key string, sim float64, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p := s.parts[part]
	if p == nil {
		return "", 0, false
	}
	now := time.Now()
	best := -1.0
	for _, e := range p.entries {
		if now.After(e.exp) {
			continue
		}
		if c := dot(vec, e.vec); c > best {
			best, key = c, e.key
		}
	}
	if best >= threshold {
		return key, best, true
	}
	return "", best, false
}

func (s *Semantic) Add(part string, vec []float32, key string, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.parts[part]
	if p == nil {
		p = &partition{}
		s.parts[part] = p
	}
	e := semEntry{vec: vec, key: key, exp: time.Now().Add(ttl)}
	if len(p.entries) < s.capacity {
		p.entries = append(p.entries, e)
		return
	}
	p.entries[p.next] = e // ring buffer: evict oldest
	p.next = (p.next + 1) % s.capacity
}

func dot(a, b []float32) float64 {
	if len(a) != len(b) {
		return -1
	}
	var s float64
	for i := range a {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}

func normalize(v []float32) []float32 {
	var n float64
	for _, x := range v {
		n += float64(x) * float64(x)
	}
	if n == 0 {
		return v
	}
	inv := float32(1 / math.Sqrt(n))
	for i := range v {
		v[i] *= inv
	}
	return v
}
