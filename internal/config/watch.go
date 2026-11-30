package config

import (
	"bytes"
	"context"
	"crypto/sha256"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Watch reloads the config file when its contents change (polled every
// `every`) or when the process gets SIGHUP. A config that fails to parse or
// validate is logged and ignored: the gateway keeps serving the last good one.
func Watch(ctx context.Context, path string, every time.Duration, log *slog.Logger, apply func(*Config)) {
	last := fileHash(path)
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		forced := false
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-hup:
			forced = true
		}
		h := fileHash(path)
		if h == nil || (!forced && bytes.Equal(h, last)) {
			continue
		}
		last = h
		c, err := Load(path)
		if err != nil {
			log.Error("config reload rejected; keeping previous config", "err", err)
			continue
		}
		apply(c)
		log.Info("config reloaded", "routes", len(c.Routes), "tenants", len(c.Tenants))
	}
}

func fileHash(path string) []byte {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	h := sha256.Sum256(b)
	return h[:]
}
