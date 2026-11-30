package router

import (
	"math/rand/v2"
	"testing"
	"time"
)

func TestBreakerLifecycle(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(2, time.Second)
	b.now = func() time.Time { return now }
	b.Failure()
	if b.State() != Closed {
		t.Fatal("opened too early")
	}
	b.Failure()
	if b.State() != Open || b.Allow() {
		t.Fatal("should be open and reject")
	}
	now = now.Add(time.Second)
	if !b.Allow() || b.Allow() {
		t.Fatal("half-open must allow exactly one probe")
	}
	b.Failure()
	if b.State() != Open {
		t.Fatal("failed probe must re-open")
	}
	now = now.Add(time.Second)
	b.Allow()
	b.Success()
	if b.State() != Closed || !b.Allow() {
		t.Fatal("successful probe must close")
	}
}

func TestWeightedAndOpenLast(t *testing.T) {
	a := &Target{Name: "a", Weight: 3, Breaker: NewBreaker(1, time.Hour)}
	b := &Target{Name: "b", Weight: 1, Breaker: NewBreaker(1, time.Hour)}
	r := &Route{Strategy: Weighted, Targets: []*Target{a, b}}
	rng := rand.New(rand.NewPCG(1, 2))
	first := map[string]int{}
	for range 4000 {
		first[r.Candidates(rng)[0].Name]++
	}
	if f := float64(first["a"]) / 4000; f < 0.72 || f > 0.78 {
		t.Fatalf("a first %.3f of the time, want ~0.75", f)
	}
	a.Breaker.Failure()
	for range 100 {
		if r.Candidates(rng)[0] != b {
			t.Fatal("open target was not moved last")
		}
	}
}

func TestLowestCostAndLatency(t *testing.T) {
	cheap := &Target{Name: "cheap", InputUSDPerM: 0.1, Breaker: NewBreaker(1, time.Hour)}
	dear := &Target{Name: "dear", InputUSDPerM: 5, Breaker: NewBreaker(1, time.Hour)}
	r := &Route{Strategy: LowestCost, Targets: []*Target{dear, cheap}}
	if r.Candidates(nil)[0] != cheap {
		t.Fatal("lowest_cost")
	}
	dear.ObserveLatency(5 * time.Millisecond)
	cheap.ObserveLatency(50 * time.Millisecond)
	r.Strategy = LowestLatency
	if r.Candidates(nil)[0] != dear {
		t.Fatal("lowest_latency")
	}
	if got := cheap.CostMicros(1_000_000, 0); got != 100_000 {
		t.Fatalf("cost %d", got)
	}
}
