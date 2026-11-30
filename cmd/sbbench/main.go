// Command sbbench is a closed-loop HTTP load generator for chat completions.
// It prints one JSON line with throughput and latency percentiles.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	url := flag.String("url", "http://127.0.0.1:8080/v1/chat/completions", "endpoint")
	key := flag.String("key", "", "bearer key")
	model := flag.String("model", "chat", "model alias")
	c := flag.Int("c", 64, "concurrent connections")
	d := flag.Duration("d", 15*time.Second, "duration")
	warm := flag.Duration("warmup", 2*time.Second, "warm-up (not measured)")
	stream := flag.Bool("stream", false, "stream responses")
	unique := flag.Bool("unique", true, "make every prompt unique (defeats caching)")
	label := flag.String("label", "", "label in the output")
	flag.Parse()

	tr := &http.Transport{MaxIdleConns: *c * 2, MaxIdleConnsPerHost: *c * 2, MaxConnsPerHost: *c,
		DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext, IdleConnTimeout: time.Minute}
	client := &http.Client{Transport: tr, Timeout: 2 * time.Minute}

	var seq atomic.Int64
	one := func() (time.Duration, bool) {
		n := seq.Add(1)
		prompt := "Summarize the benefits of unit testing in two sentences."
		if *unique {
			prompt = fmt.Sprintf("%s (request %d)", prompt, n)
		}
		body, _ := json.Marshal(map[string]any{"model": *model, "stream": *stream, "max_tokens": 64,
			"messages": []map[string]string{{"role": "user", "content": prompt}}})
		req, _ := http.NewRequest("POST", *url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if *key != "" {
			req.Header.Set("Authorization", "Bearer "+*key)
		}
		t0 := time.Now()
		resp, err := client.Do(req)
		if err != nil {
			return time.Since(t0), false
		}
		ok := resp.StatusCode == 200
		if *stream && ok {
			sc := bufio.NewScanner(resp.Body)
			done := false
			for sc.Scan() {
				if strings.HasPrefix(sc.Text(), "data: [DONE]") {
					done = true
				}
			}
			ok = done
		} else {
			io.Copy(io.Discard, resp.Body)
		}
		resp.Body.Close()
		return time.Since(t0), ok
	}

	ctx, cancel := context.WithTimeout(context.Background(), *warm+*d)
	defer cancel()
	measureFrom := time.Now().Add(*warm)
	var mu sync.Mutex
	var lats []time.Duration
	var okN, errN int64
	var wg sync.WaitGroup
	for range *c {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, 4096)
			var lok, lerr int64
			for ctx.Err() == nil {
				start := time.Now()
				lat, ok := one()
				if start.Before(measureFrom) || ctx.Err() != nil {
					continue
				}
				if ok {
					lok++
					local = append(local, lat)
				} else {
					lerr++
				}
			}
			mu.Lock()
			lats = append(lats, local...)
			okN += lok
			errN += lerr
			mu.Unlock()
		}()
	}
	wg.Wait()
	slices.Sort(lats)
	pct := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		return float64(lats[min(len(lats)-1, int(p*float64(len(lats))))].Microseconds()) / 1000
	}
	out := map[string]any{"label": *label, "concurrency": *c, "duration_s": d.Seconds(), "stream": *stream,
		"ok": okN, "errors": errN, "rps": float64(okN) / d.Seconds(),
		"p50_ms": pct(.50), "p90_ms": pct(.90), "p99_ms": pct(.99), "max_ms": pct(1)}
	json.NewEncoder(os.Stdout).Encode(out)
}
