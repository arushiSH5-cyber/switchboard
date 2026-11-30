// Package ledger records one row per request in Postgres, asynchronously and in
// batches, so the hot path never waits on the database.
package ledger

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
CREATE TABLE IF NOT EXISTS usage (
    id                BIGSERIAL PRIMARY KEY,
    ts                TIMESTAMPTZ NOT NULL,
    request_id        TEXT NOT NULL,
    tenant            TEXT NOT NULL,
    team              TEXT NOT NULL,
    route             TEXT NOT NULL,
    provider          TEXT NOT NULL,
    model             TEXT NOT NULL,
    status            INT  NOT NULL,
    cache             TEXT NOT NULL,
    stream            BOOLEAN NOT NULL,
    prompt_tokens     INT NOT NULL,
    completion_tokens INT NOT NULL,
    cost_micros       BIGINT NOT NULL,
    saved_micros      BIGINT NOT NULL,
    latency_ms        DOUBLE PRECISION NOT NULL,
    attempts          INT NOT NULL,
    redactions        INT NOT NULL
);
CREATE INDEX IF NOT EXISTS usage_ts ON usage (ts);
CREATE INDEX IF NOT EXISTS usage_team_ts ON usage (team, ts);`

type Record struct {
	TS               time.Time
	RequestID        string
	Tenant, Team     string
	Route, Provider  string
	Model            string
	Status           int
	Cache            string // miss | exact | semantic | off
	Stream           bool
	PromptTokens     int
	CompletionTokens int
	CostMicros       int64
	SavedMicros      int64
	LatencyMs        float64
	Attempts         int
	Redactions       int
}

type Ledger struct {
	pool    *pgxpool.Pool
	ch      chan Record
	log     *slog.Logger
	Dropped atomic.Int64
	done    chan struct{}
}

func Open(ctx context.Context, url string, log *slog.Logger) (*Ledger, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, err
	}
	l := &Ledger{pool: pool, ch: make(chan Record, 20000), log: log, done: make(chan struct{})}
	go l.run()
	return l, nil
}

// Write never blocks: if the buffer is full the record is dropped and counted.
func (l *Ledger) Write(r Record) {
	if l == nil {
		return
	}
	select {
	case l.ch <- r:
	default:
		l.Dropped.Add(1)
	}
}

func (l *Ledger) run() {
	defer close(l.done)
	batch := make([]Record, 0, 1000)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	flush := func() {
		if len(batch) == 0 {
			return
		}
		rows := make([][]any, len(batch))
		for i, r := range batch {
			rows[i] = []any{r.TS, r.RequestID, r.Tenant, r.Team, r.Route, r.Provider, r.Model, r.Status, r.Cache,
				r.Stream, r.PromptTokens, r.CompletionTokens, r.CostMicros, r.SavedMicros, r.LatencyMs, r.Attempts, r.Redactions}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := l.pool.CopyFrom(ctx, pgx.Identifier{"usage"}, []string{"ts", "request_id", "tenant", "team", "route",
			"provider", "model", "status", "cache", "stream", "prompt_tokens", "completion_tokens", "cost_micros",
			"saved_micros", "latency_ms", "attempts", "redactions"}, pgx.CopyFromRows(rows))
		cancel()
		if err != nil {
			l.log.Warn("ledger flush failed", "rows", len(batch), "err", err)
			l.Dropped.Add(int64(len(batch)))
		}
		batch = batch[:0]
	}
	for {
		select {
		case r, ok := <-l.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, r)
			if len(batch) == cap(batch) {
				flush()
			}
		case <-tick.C:
			flush()
		}
	}
}

// Close flushes buffered records.
func (l *Ledger) Close() {
	if l == nil {
		return
	}
	close(l.ch)
	<-l.done
	l.pool.Close()
}

type Row struct {
	Key              string  `json:"key"`
	Requests         int64   `json:"requests"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CostUSD          float64 `json:"cost_usd"`
	SavedUSD         float64 `json:"saved_usd"`
	CacheHits        int64   `json:"cache_hits"`
	Errors           int64   `json:"errors"`
	P50LatencyMs     float64 `json:"p50_latency_ms"`
	P95LatencyMs     float64 `json:"p95_latency_ms"`
}

// Summary aggregates usage since `since`, grouped by team, model or provider.
func (l *Ledger) Summary(ctx context.Context, by string, since time.Time) ([]Row, error) {
	col := map[string]string{"team": "team", "model": "route", "provider": "provider", "tenant": "tenant"}[by]
	if col == "" {
		col = "team"
	}
	rows, err := l.pool.Query(ctx, `SELECT `+col+`, count(*), sum(prompt_tokens), sum(completion_tokens),
		sum(cost_micros)/1e6, sum(saved_micros)/1e6, count(*) FILTER (WHERE cache IN ('exact','semantic')),
		count(*) FILTER (WHERE status >= 400),
		coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms), 0),
		coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0)
		FROM usage WHERE ts >= $1 GROUP BY 1 ORDER BY 5 DESC`, since)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Row, error) {
		var x Row
		err := r.Scan(&x.Key, &x.Requests, &x.PromptTokens, &x.CompletionTokens, &x.CostUSD, &x.SavedUSD,
			&x.CacheHits, &x.Errors, &x.P50LatencyMs, &x.P95LatencyMs)
		return x, err
	})
}
