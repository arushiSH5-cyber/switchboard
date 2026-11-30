package limit

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestMemoryBucket(t *testing.T) {
	m := NewMemory()
	now := time.Unix(0, 0)
	m.now = func() time.Time { return now }
	ctx := context.Background()
	for i := range 5 {
		if d, _ := m.Take(ctx, "k", 5, 1, 1); !d.Allowed {
			t.Fatalf("take %d denied", i)
		}
	}
	d, _ := m.Take(ctx, "k", 5, 1, 1)
	if d.Allowed || d.RetryAfter != time.Second {
		t.Fatalf("want denial with 1s retry, got %+v", d)
	}
	now = now.Add(2 * time.Second)
	if d, _ := m.Take(ctx, "k", 5, 1, 2); !d.Allowed {
		t.Fatal("refill failed")
	}
	// refunds never exceed capacity
	m.Take(ctx, "k", 5, 1, -100)
	if d, _ := m.Take(ctx, "k", 5, 1, 0); d.Remaining != 5 {
		t.Fatalf("remaining %v", d.Remaining)
	}
}

// TestRedisBucketConcurrent needs a Redis; set SB_TEST_REDIS=redis://127.0.0.1:6379/15.
func TestRedisBucketConcurrent(t *testing.T) {
	url := os.Getenv("SB_TEST_REDIS")
	if url == "" {
		t.Skip("SB_TEST_REDIS not set")
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()
	ctx := context.Background()
	key := "test:" + time.Now().Format("150405.000000")
	l := NewRedis(rdb)
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				if d, err := l.Take(ctx, key, 100, 0.001, 1); err == nil && d.Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if n := allowed.Load(); n != 100 {
		t.Fatalf("1000 concurrent takes on a 100-token bucket allowed %d", n)
	}
	b := NewRedisBudget(rdb)
	team := "t" + key
	b.Add(ctx, team, 250)
	if v, _ := b.Spent(ctx, team); v != 250 {
		t.Fatalf("budget %d", v)
	}
}
