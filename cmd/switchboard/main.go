// Command switchboard runs the LLM gateway.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/arushiSH5-cyber/switchboard/internal/cache"
	"github.com/arushiSH5-cyber/switchboard/internal/config"
	"github.com/arushiSH5-cyber/switchboard/internal/gateway"
	"github.com/arushiSH5-cyber/switchboard/internal/ledger"
	"github.com/arushiSH5-cyber/switchboard/internal/limit"
	"github.com/arushiSH5-cyber/switchboard/internal/telemetry"
)

func main() {
	path := flag.String("config", "switchboard.json", "config file (reloaded on change or SIGHUP)")
	listen := flag.String("listen", "", "override the config's listen address")
	pprofAddr := flag.String("pprof", "", "serve net/http/pprof on this address (e.g. 127.0.0.1:6060)")
	hashKey := flag.String("hash-key", "", "print the SHA-256 of a client key for the config, then exit")
	verbose := flag.Bool("v", false, "debug logging")
	flag.Parse()

	if *hashKey != "" {
		os.Stdout.WriteString(config.HashKey(*hashKey) + "\n")
		return
	}
	lvl := slog.LevelInfo
	if *verbose {
		lvl = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))

	cfg, err := config.Load(*path)
	if err != nil {
		log.Error("load config", "err", err)
		os.Exit(1)
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opt := gateway.Options{Log: log, Metrics: telemetry.NewMetrics()}
	tracer, shutdownTracing, err := telemetry.InitTracing(ctx)
	if err != nil {
		log.Error("tracing", "err", err)
		os.Exit(1)
	}
	opt.Tracer = tracer
	if cfg.RedisURL != "" {
		ro, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			log.Error("redis_url", "err", err)
			os.Exit(1)
		}
		ro.PoolSize = 256
		rdb := redis.NewClient(ro)
		if err := rdb.Ping(ctx).Err(); err != nil {
			log.Error("redis unreachable", "err", err)
			os.Exit(1)
		}
		opt.Limiter, opt.Budget, opt.Store = limit.NewRedis(rdb), limit.NewRedisBudget(rdb), cache.NewRedisStore(rdb)
		log.Info("using redis for limits, budgets and exact cache")
	} else {
		log.Warn("no redis_url: limits and cache are per-process (fine for one replica only)")
	}
	if cfg.DatabaseURL != "" {
		l, err := ledger.Open(ctx, cfg.DatabaseURL, log)
		if err != nil {
			log.Error("ledger", "err", err)
			os.Exit(1)
		}
		defer l.Close()
		opt.Ledger = l
	}

	gw, err := gateway.New(cfg, opt)
	if err != nil {
		log.Error("gateway", "err", err)
		os.Exit(1)
	}
	go config.Watch(ctx, *path, time.Second, log, func(c *config.Config) {
		c.Listen = cfg.Listen // the listener can't move without a restart
		gw.Apply(c)
	})
	if *pprofAddr != "" {
		go func() { log.Info("pprof", "addr", *pprofAddr); http.ListenAndServe(*pprofAddr, nil) }()
	}

	srv := &http.Server{Addr: cfg.Listen, Handler: gw.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
		shutdownTracing(sctx)
	}()
	log.Info("switchboard listening", "addr", cfg.Listen, "routes", len(cfg.Routes), "tenants", len(cfg.Tenants))
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}
