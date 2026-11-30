// Package config loads and validates the gateway's JSON config. Secrets are
// never stored in the file: provider keys are read from named environment
// variables, and client API keys are stored only as SHA-256 hashes.
package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type Config struct {
	Listen      string              `json:"listen"`
	RedisURL    string              `json:"redis_url"`    // empty = in-memory limits/cache (single replica)
	DatabaseURL string              `json:"database_url"` // empty = no usage ledger
	Providers   map[string]Provider `json:"providers"`
	Routes      map[string]Route    `json:"routes"`
	Tenants     []Tenant            `json:"tenants"`
	Global      Global              `json:"global"`
	Retry       Retry               `json:"retry"`
	Breaker     Breaker             `json:"breaker"`
	Timeouts    Timeouts            `json:"timeouts"`
	Embedder    *Embedder           `json:"embedder"`
	FailOpen    bool                `json:"fail_open_on_redis_error"`
	AdminKeys   []string            `json:"admin_keys_sha256"` // keys allowed to read /admin/usage
}

type Provider struct {
	Type          string `json:"type"` // openai | anthropic
	BaseURL       string `json:"base_url"`
	APIKeyEnv     string `json:"api_key_env"`
	UsageInStream bool   `json:"usage_in_stream"`
}

type Target struct {
	Provider      string  `json:"provider"`
	Model         string  `json:"model"`
	Weight        int     `json:"weight"`
	InputUSDPerM  float64 `json:"input_usd_per_mtok"`
	OutputUSDPerM float64 `json:"output_usd_per_mtok"`
}

type Route struct {
	Strategy string   `json:"strategy"` // weighted | lowest_latency | lowest_cost | ordered
	Targets  []Target `json:"targets"`
	Cache    *Cache   `json:"cache"`
}

type Cache struct {
	Exact             bool    `json:"exact"`
	SemanticThreshold float64 `json:"semantic_threshold"` // 0 = semantic cache off
	TTLSeconds        int     `json:"ttl_seconds"`
}

type Tenant struct {
	Name              string   `json:"name"`
	Team              string   `json:"team"`
	KeysSHA256        []string `json:"keys_sha256"`
	RequestsPerMinute float64  `json:"requests_per_minute"` // 0 = unlimited
	TokensPerMinute   float64  `json:"tokens_per_minute"`   // 0 = unlimited
	DailyBudgetUSD    float64  `json:"daily_budget_usd"`    // hard cap, 0 = none
	SoftBudgetUSD     float64  `json:"soft_budget_usd"`     // warn header, 0 = none
	AllowedRoutes     []string `json:"allowed_routes"`      // empty = all
	RedactPII         bool     `json:"redact_pii"`
}

type Global struct {
	RequestsPerSecond float64 `json:"requests_per_second"`
}

type Retry struct {
	MaxAttempts  int `json:"max_attempts"`
	BackoffMinMs int `json:"backoff_min_ms"`
	BackoffMaxMs int `json:"backoff_max_ms"`
}

type Breaker struct {
	FailureThreshold int `json:"failure_threshold"`
	CooldownMs       int `json:"cooldown_ms"`
}

type Timeouts struct {
	ConnectMs   int `json:"connect_ms"`
	FirstByteMs int `json:"first_byte_ms"`
	TotalMs     int `json:"total_ms"`
}

type Embedder struct {
	Provider string `json:"provider"` // a provider name, or "" for the local hash embedder
	Model    string `json:"model"`
}

func HashKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(b)
}

func Parse(b []byte) (*Config, error) {
	var c Config
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	c.defaults()
	return &c, c.Validate()
}

func (c *Config) defaults() {
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8080"
	}
	if c.Retry.MaxAttempts == 0 {
		c.Retry.MaxAttempts = 3
	}
	if c.Retry.BackoffMaxMs == 0 {
		c.Retry.BackoffMinMs, c.Retry.BackoffMaxMs = 20, 100
	}
	if c.Breaker.FailureThreshold == 0 {
		c.Breaker.FailureThreshold = 5
	}
	if c.Breaker.CooldownMs == 0 {
		c.Breaker.CooldownMs = 5000
	}
	if c.Timeouts.ConnectMs == 0 {
		c.Timeouts.ConnectMs = 2000
	}
	if c.Timeouts.FirstByteMs == 0 {
		c.Timeouts.FirstByteMs = 30000
	}
	if c.Timeouts.TotalMs == 0 {
		c.Timeouts.TotalMs = 300000
	}
	for name, r := range c.Routes {
		if r.Strategy == "" {
			r.Strategy = "weighted"
		}
		if r.Cache != nil && r.Cache.TTLSeconds == 0 {
			r.Cache.TTLSeconds = 3600
		}
		c.Routes[name] = r
	}
}

func (c *Config) Validate() error {
	var errs []string
	for name, p := range c.Providers {
		if p.Type != "openai" && p.Type != "anthropic" {
			errs = append(errs, fmt.Sprintf("provider %q: type must be openai or anthropic", name))
		}
		if p.BaseURL == "" {
			errs = append(errs, fmt.Sprintf("provider %q: base_url required", name))
		}
	}
	if len(c.Routes) == 0 {
		errs = append(errs, "at least one route is required")
	}
	for name, r := range c.Routes {
		switch r.Strategy {
		case "weighted", "lowest_latency", "lowest_cost", "ordered":
		default:
			errs = append(errs, fmt.Sprintf("route %q: unknown strategy %q", name, r.Strategy))
		}
		if len(r.Targets) == 0 {
			errs = append(errs, fmt.Sprintf("route %q: needs at least one target", name))
		}
		for _, t := range r.Targets {
			if _, ok := c.Providers[t.Provider]; !ok {
				errs = append(errs, fmt.Sprintf("route %q: unknown provider %q", name, t.Provider))
			}
		}
		if r.Cache != nil && (r.Cache.SemanticThreshold < 0 || r.Cache.SemanticThreshold > 1) {
			errs = append(errs, fmt.Sprintf("route %q: semantic_threshold must be in [0,1]", name))
		}
	}
	seen := map[string]string{}
	for _, t := range c.Tenants {
		if t.Name == "" || t.Team == "" {
			errs = append(errs, "every tenant needs name and team")
		}
		for _, k := range t.KeysSHA256 {
			if len(k) != 64 {
				errs = append(errs, fmt.Sprintf("tenant %q: keys_sha256 must be hex SHA-256 hashes, not raw keys", t.Name))
			}
			if other, dup := seen[k]; dup {
				errs = append(errs, fmt.Sprintf("key hash shared by tenants %q and %q", other, t.Name))
			}
			seen[k] = t.Name
		}
		for _, r := range t.AllowedRoutes {
			if _, ok := c.Routes[r]; !ok {
				errs = append(errs, fmt.Sprintf("tenant %q: unknown route %q", t.Name, r))
			}
		}
		if t.SoftBudgetUSD > 0 && t.DailyBudgetUSD > 0 && t.SoftBudgetUSD > t.DailyBudgetUSD {
			errs = append(errs, fmt.Sprintf("tenant %q: soft budget above hard budget", t.Name))
		}
	}
	for _, k := range c.AdminKeys {
		if len(k) != 64 {
			errs = append(errs, "admin_keys_sha256 must be hex SHA-256 hashes, not raw keys")
		}
	}
	if c.Embedder != nil && c.Embedder.Provider != "" {
		if _, ok := c.Providers[c.Embedder.Provider]; !ok {
			errs = append(errs, fmt.Sprintf("embedder: unknown provider %q", c.Embedder.Provider))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("config invalid:\n  %s", strings.Join(errs, "\n  "))
	}
	return nil
}
