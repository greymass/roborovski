package main

import (
	"fmt"
	"os"
	"time"

	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/services/apiproxy/internal/middleware"
)

type RouteConfig struct {
	Path          string `name:"path"`
	Suffix        string `name:"suffix"`
	Backend       string `name:"backend"`
	Timeout       int    `name:"timeout"`
	RateLimit     int    `name:"rate-limit"`
	CacheDuration int    `name:"cache-duration"`
}

type Config struct {
	Debug           bool     `name:"debug" help:"Enable debug logging (all categories)"`
	GOGC            int      `name:"gogc" default:"100" help:"Go GC target percentage"`
	HTTPListen      string   `name:"http-listen" default:":8080" help:"HTTP API TCP address ('none' to disable)"`
	HTTPSocket      string   `name:"http-socket" default:"./apiproxy.sock" help:"HTTP API Unix socket ('none' to disable)"`
	MetricsListen   string   `name:"metrics-listen" default:"none" help:"Metrics endpoint address (e.g., 'localhost:9090' or '/path/to/metrics.sock')"`
	LogFile         string   `name:"log-file" help:"Log output file path (logs to both stdout and file when set)"`
	LogFilter       []string `name:"log-filter" default:"startup,http,proxy" help:"Log category filter (comma-separated)"`
	Profile         bool     `name:"profile" help:"Enable periodic CPU profiling"`
	ProfileInterval int      `name:"profile-interval" default:"60" help:"Profile logging interval in seconds"`
	PprofPort       string   `name:"pprof-port" help:"Port for pprof debugging endpoint"`
	Workers         int      `name:"workers" default:"16" help:"Number of worker threads"`

	TrustedProxies      []string `name:"trusted-proxies" help:"Addresses or CIDRs of proxies whose client IP header is trusted ('cloudflare' adds Cloudflare's ranges)"`
	ClientIPHeader      string   `name:"client-ip-header" default:"X-Forwarded-For" help:"Header a trusted proxy puts the client IP in"`
	RequireTrustedProxy bool     `name:"require-trusted-proxy" help:"Answer 403 to TCP peers outside trusted-proxies"`

	GlobalRateLimit       int `name:"global-rate-limit" default:"1000" help:"Requests per second one client may make across all routes (burst is twice this)"`
	GlobalCacheDuration   int `name:"global-cache-duration" default:"1" help:"Global cache duration in seconds"`
	GlobalTimeout         int `name:"global-timeout" default:"30" help:"Seconds a route's backend request may take, response body included, when the route sets no timeout"`
	MaxConcurrentRequests int `name:"max-concurrent-requests" default:"10000" help:"Max concurrent requests"`

	CircuitBreakerThreshold    int `name:"circuit-breaker-threshold" default:"5" help:"Consecutive backend failures that open the backend's circuit"`
	CircuitBreakerOpenDuration int `name:"circuit-breaker-open-duration" default:"10" help:"Seconds a circuit stays open before health probes can close it"`

	Routes []RouteConfig `sections:"route"`
}

func loadConfig(configPath string) (*Config, error) {
	cfg := &Config{}
	args := os.Args[1:]
	if configPath != "" {
		args = []string{"-config", configPath}
	}
	if err := config.LoadWithOptions(cfg, args, &config.LoadOptions{
		ConfigFlag:    "config",
		DefaultConfig: "./config.ini",
		StrictINI:     true,
	}); err != nil {
		return nil, err
	}

	for i := range cfg.Routes {
		if cfg.Routes[i].Timeout == 0 {
			cfg.Routes[i].Timeout = cfg.GlobalTimeout
		}
		if cfg.Routes[i].CacheDuration == 0 {
			cfg.Routes[i].CacheDuration = cfg.GlobalCacheDuration
		}
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.HTTPListen == "" && c.HTTPSocket == "" {
		return fmt.Errorf("at least one of http-listen or http-socket must be configured")
	}

	if len(c.Routes) == 0 {
		return fmt.Errorf("at least one route must be configured")
	}

	for i, route := range c.Routes {
		if route.Path == "" {
			return fmt.Errorf("route %d: path cannot be empty", i+1)
		}
		if route.Backend == "" {
			return fmt.Errorf("route %d: backend cannot be empty", i+1)
		}
		if route.Timeout <= 0 {
			return fmt.Errorf("route %d: timeout must be > 0", i+1)
		}
		if route.RateLimit < 0 {
			return fmt.Errorf("route %d: rate-limit must be >= 0", i+1)
		}
	}

	trusted, err := middleware.ParseTrustedProxies(c.TrustedProxies)
	if err != nil {
		return err
	}
	if c.RequireTrustedProxy && len(trusted) == 0 {
		return fmt.Errorf("require-trusted-proxy needs at least one trusted-proxies entry")
	}

	if c.GlobalRateLimit <= 0 {
		return fmt.Errorf("global-rate-limit must be > 0")
	}
	if c.GlobalTimeout <= 0 {
		return fmt.Errorf("global-timeout must be > 0")
	}
	if c.MaxConcurrentRequests <= 0 {
		return fmt.Errorf("max-concurrent-requests must be > 0")
	}
	if c.CircuitBreakerThreshold <= 0 {
		return fmt.Errorf("circuit-breaker-threshold must be > 0")
	}
	if c.CircuitBreakerOpenDuration <= 0 {
		return fmt.Errorf("circuit-breaker-open-duration must be > 0")
	}

	return nil
}

const writeTimeoutMargin = 5 * time.Second

func (c *Config) WriteTimeout() time.Duration {
	longest := 0
	for _, route := range c.Routes {
		longest = max(longest, route.Timeout)
	}
	return time.Duration(longest)*time.Second + writeTimeoutMargin
}

func optionLogCategories(cfg *Config) []string {
	if cfg.Profile {
		return []string{"profiler"}
	}
	return nil
}
