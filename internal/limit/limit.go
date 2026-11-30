// Package limit implements token-bucket rate limits and daily budgets, backed
// by Redis (shared by every gateway replica) or by memory (single process).
package limit

import (
	"context"
	_ "embed"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Limiter takes cost units from a bucket that holds `capacity` and refills at
// `perSec`. A negative cost refunds units (capped at capacity), used to give
// back over-reserved tokens once the real usage is known.
type Limiter interface {
	Take(ctx context.Context, key string, capacity, perSec, cost float64) (Decision, error)
}

type Decision struct {
	Allowed    bool
	Remaining  float64
	RetryAfter time.Duration
}

//go:embed token_bucket.lua
var tokenBucketLua string

// Redis runs the bucket math inside Redis in one Lua script, using Redis's own
// clock, so N gateway replicas share one exact bucket with no clock skew.
type Redis struct {
	rdb    redis.UniversalClient
	script *redis.Script
	prefix string
}

func NewRedis(rdb redis.UniversalClient) *Redis {
	return &Redis{rdb: rdb, script: redis.NewScript(tokenBucketLua), prefix: "sb:rl:"}
}

func (r *Redis) Take(ctx context.Context, key string, capacity, perSec, cost float64) (Decision, error) {
	res, err := r.script.Run(ctx, r.rdb, []string{r.prefix + key},
		strconv.FormatFloat(capacity, 'f', -1, 64), strconv.FormatFloat(perSec, 'f', -1, 64),
		strconv.FormatFloat(cost, 'f', -1, 64)).Slice()
	if err != nil {
		return Decision{}, err
	}
	rem, _ := strconv.ParseFloat(res[1].(string), 64)
	return Decision{Allowed: res[0].(int64) == 1, Remaining: rem,
		RetryAfter: time.Duration(res[2].(int64)) * time.Millisecond}, nil
}

// Memory is a process-local limiter with the same semantics.
type Memory struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
}

type bucket struct {
	tokens float64
	ts     time.Time
}

func NewMemory() *Memory { return &Memory{buckets: map[string]*bucket{}, now: time.Now} }

func (m *Memory) Take(_ context.Context, key string, capacity, perSec, cost float64) (Decision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	b, ok := m.buckets[key]
	if !ok {
		b = &bucket{tokens: capacity, ts: now}
		m.buckets[key] = b
	}
	b.tokens = math.Min(capacity, b.tokens+now.Sub(b.ts).Seconds()*perSec)
	b.ts = now
	if b.tokens >= cost {
		b.tokens -= cost
		if b.tokens > capacity {
			b.tokens = capacity
		}
		return Decision{Allowed: true, Remaining: b.tokens}, nil
	}
	wait := time.Duration((cost - b.tokens) / perSec * float64(time.Second))
	return Decision{Allowed: false, Remaining: b.tokens, RetryAfter: wait}, nil
}

// Budget tracks spend per team per UTC day, in micro-dollars.
type Budget interface {
	Spent(ctx context.Context, team string) (int64, error)
	Add(ctx context.Context, team string, micros int64) (int64, error)
}

func dayKey(team string, t time.Time) string {
	return "sb:budget:" + team + ":" + t.UTC().Format("20060102")
}

type RedisBudget struct{ rdb redis.UniversalClient }

func NewRedisBudget(rdb redis.UniversalClient) *RedisBudget { return &RedisBudget{rdb: rdb} }

func (b *RedisBudget) Spent(ctx context.Context, team string) (int64, error) {
	v, err := b.rdb.Get(ctx, dayKey(team, time.Now())).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return v, err
}

func (b *RedisBudget) Add(ctx context.Context, team string, micros int64) (int64, error) {
	k := dayKey(team, time.Now())
	pipe := b.rdb.TxPipeline()
	incr := pipe.IncrBy(ctx, k, micros)
	pipe.Expire(ctx, k, 48*time.Hour)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

type MemoryBudget struct {
	mu sync.Mutex
	m  map[string]int64
}

func NewMemoryBudget() *MemoryBudget { return &MemoryBudget{m: map[string]int64{}} }

func (b *MemoryBudget) Spent(_ context.Context, team string) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.m[dayKey(team, time.Now())], nil
}

func (b *MemoryBudget) Add(_ context.Context, team string, micros int64) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := dayKey(team, time.Now())
	b.m[k] += micros
	return b.m[k], nil
}
