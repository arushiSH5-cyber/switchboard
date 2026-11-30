// Package router picks upstream targets for a model alias: weighted, latency-
// or cost-aware ordering, with a circuit breaker per target.
package router

import (
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/arushiSH5-cyber/switchboard/internal/provider"
)

type BreakerState int

const (
	Closed BreakerState = iota
	Open
	HalfOpen
)

func (s BreakerState) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

// Breaker opens after `threshold` consecutive failures, rejects calls for
// `cooldown`, then lets a single probe through (half-open).
type Breaker struct {
	mu        sync.Mutex
	state     BreakerState
	failures  int
	openedAt  time.Time
	probing   bool
	threshold int
	cooldown  time.Duration
	now       func() time.Time
	OnChange  func(BreakerState)
}

func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	if threshold <= 0 {
		threshold = 5
	}
	return &Breaker{threshold: threshold, cooldown: cooldown, now: time.Now}
}

func (b *Breaker) setState(s BreakerState) {
	if b.state != s {
		b.state = s
		if b.OnChange != nil {
			b.OnChange(s)
		}
	}
}

// Allow reports whether a call may proceed. In half-open state only one probe is allowed.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Closed:
		return true
	case Open:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false
		}
		b.setState(HalfOpen)
		b.probing = true
		return true
	default: // HalfOpen
		if b.probing {
			return false
		}
		b.probing = true
		return true
	}
}

func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures, b.probing = 0, false
	b.setState(Closed)
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.probing = false
	if b.state == HalfOpen {
		b.openedAt = b.now()
		b.setState(Open)
		return
	}
	b.failures++
	if b.failures >= b.threshold && b.state == Closed {
		b.openedAt = b.now()
		b.setState(Open)
	}
}

// Release gives back a probe slot without judging the upstream (used when the
// client cancelled the request).
func (b *Breaker) Release() {
	b.mu.Lock()
	b.probing = false
	b.mu.Unlock()
}

func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && b.now().Sub(b.openedAt) >= b.cooldown {
		return HalfOpen
	}
	return b.state
}

type Target struct {
	Name          string // provider name, for metrics and headers
	Provider      provider.Provider
	Model         string // upstream model id
	Weight        int
	InputUSDPerM  float64
	OutputUSDPerM float64
	Breaker       *Breaker

	mu   sync.Mutex
	ewma float64 // latency EWMA in ms; 0 = no data yet
}

func (t *Target) ObserveLatency(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000
	t.mu.Lock()
	if t.ewma == 0 {
		t.ewma = ms
	} else {
		t.ewma = 0.8*t.ewma + 0.2*ms
	}
	t.mu.Unlock()
}

// InheritHealth carries the breaker and latency estimate of the same upstream
// across a config reload, so a reload doesn't reset a tripped breaker.
func (t *Target) InheritHealth(old *Target) {
	t.Breaker = old.Breaker
	t.ewma = old.LatencyEWMA()
}

func (t *Target) LatencyEWMA() float64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ewma
}

// CostMicros returns the cost of a call in micro-dollars.
func (t *Target) CostMicros(in, out int) int64 {
	return int64(math.Round(float64(in)*t.InputUSDPerM + float64(out)*t.OutputUSDPerM))
}

type Strategy string

const (
	Weighted      Strategy = "weighted"
	LowestLatency Strategy = "lowest_latency"
	LowestCost    Strategy = "lowest_cost"
	Ordered       Strategy = "ordered" // primary, then fallbacks in config order
)

type Route struct {
	Alias    string
	Strategy Strategy
	Targets  []*Target
}

// Candidates returns the order to try targets in. Targets whose breaker is
// open go last: they are only tried if every healthy target failed.
func (r *Route) Candidates(rng *rand.Rand) []*Target {
	ts := slices.Clone(r.Targets)
	switch r.Strategy {
	case LowestLatency:
		slices.SortStableFunc(ts, func(a, b *Target) int {
			la, lb := a.LatencyEWMA(), b.LatencyEWMA()
			switch {
			case la == lb:
				return 0
			case la == 0: // unmeasured targets get explored first
				return -1
			case lb == 0:
				return 1
			case la < lb:
				return -1
			}
			return 1
		})
	case LowestCost:
		slices.SortStableFunc(ts, func(a, b *Target) int {
			ca, cb := a.InputUSDPerM+a.OutputUSDPerM, b.InputUSDPerM+b.OutputUSDPerM
			switch {
			case ca < cb:
				return -1
			case ca > cb:
				return 1
			}
			return 0
		})
	case Ordered:
	default: // weighted random order without replacement
		out := make([]*Target, 0, len(ts))
		for len(ts) > 0 {
			total := 0
			for _, t := range ts {
				total += max(t.Weight, 1)
			}
			pick := rng.IntN(total)
			for i, t := range ts {
				pick -= max(t.Weight, 1)
				if pick < 0 {
					out = append(out, t)
					ts = slices.Delete(ts, i, i+1)
					break
				}
			}
		}
		ts = out
	}
	slices.SortStableFunc(ts, func(a, b *Target) int {
		oa, ob := a.Breaker.State() == Open, b.Breaker.State() == Open
		switch {
		case oa == ob:
			return 0
		case ob:
			return -1
		}
		return 1
	})
	return ts
}
