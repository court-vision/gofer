package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	"gofer/internal/addresses"
)

// Config holds all configuration for the clock service (cmd/clock).
// Job-specific settings (endpoints, schedules, timeouts) are hardcoded in
// internal/jobs/registry.go — only global service settings live here.
type Config struct {
	// The data platform: live stats and the plays are asked of it. (Named BACKEND_URL
	// until 2026-12.)
	DataPlatformURL string
	PipelineAuth    string

	// The live wire (cmd/live-wire), which streams live stats and plays to
	// browsers: each live-stats answer's sheet is sent to it, and what each read
	// of the plays changed. Optional: without both the URL and the token they
	// go nowhere (the plays are still read, and kept).
	LiveWireURL   string
	LiveWireToken string

	// The metrics proxy (the repo moxie): its private URL, and its bearer, which every service
	// that sends to it has. It hears how every run and every beat went, and the clock has the
	// services in HardwareServices (HARDWARE_SERVICES, name=address) and itself measure what they
	// take. Optional, for a local run, but both or neither.
	MetricsURL       string
	MetricsToken     string
	HardwareServices []addresses.Service

	// RestateIngressURL is Restate's ingress, through which the clock reaches the
	// durable flows (internal/flows): it tells the night's object where the night
	// stands, and each outside source's that its beat has come. Required, as nothing
	// else starts that work.
	RestateIngressURL string

	// Retry settings (used by pipeline client for all requests)
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	BackoffFactor  float64

	// HTTP client settings
	RequestTimeout time.Duration

	// HTTP server. HTTP_PORT, else PORT (Railway injects it and points its
	// healthcheck at it), else 8082.
	HTTPPort string

	// Graceful shutdown drain window
	DrainTimeout time.Duration

	// Logging
	LogLevel string
	LogJSON  bool
}

// Load reads configuration from environment variables with sensible defaults.
func Load() (*Config, error) {
	cfg := &Config{
		DataPlatformURL:   getEnvOrDefault("DATA_PLATFORM_URL", "https://data.courtvision.dev"),
		PipelineAuth:      os.Getenv("PIPELINE_API_TOKEN"),
		LiveWireURL:       os.Getenv("LIVE_WIRE_URL"),
		LiveWireToken:     os.Getenv("LIVE_WIRE_TOKEN"),
		MetricsURL:        os.Getenv("METRICS_URL"),
		MetricsToken:      os.Getenv("METRICS_TOKEN"),
		RestateIngressURL: os.Getenv("RESTATE_INGRESS_URL"),
		MaxRetries:        getEnvIntOrDefault("MAX_RETRIES", 3),
		InitialBackoff:    getEnvDurationOrDefault("INITIAL_BACKOFF", 2*time.Second),
		MaxBackoff:        getEnvDurationOrDefault("MAX_BACKOFF", 30*time.Second),
		BackoffFactor:     getEnvFloatOrDefault("BACKOFF_FACTOR", 2.0),
		RequestTimeout:    getEnvDurationOrDefault("REQUEST_TIMEOUT", 30*time.Second),
		HTTPPort:          getEnvOrDefault("HTTP_PORT", getEnvOrDefault("PORT", "8082")),
		DrainTimeout:      getEnvDurationOrDefault("DRAIN_TIMEOUT", 30*time.Second),
		LogLevel:          getEnvOrDefault("LOG_LEVEL", "info"),
		LogJSON:           getEnvBoolOrDefault("LOG_JSON", true),
	}

	var err error
	if cfg.HardwareServices, err = addresses.Read("HARDWARE_SERVICES", os.Getenv("HARDWARE_SERVICES")); err != nil {
		return nil, err
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Validate checks that required configuration is present.
func (c *Config) Validate() error {
	if c.DataPlatformURL == "" {
		return errors.New("DATA_PLATFORM_URL environment variable is required")
	}
	if c.PipelineAuth == "" {
		return errors.New("PIPELINE_API_TOKEN environment variable is required")
	}
	if u, err := url.Parse(c.RestateIngressURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("RESTATE_INGRESS_URL is required, an http(s) URL: %q", c.RestateIngressURL)
	}
	if (c.MetricsURL == "") != (c.MetricsToken == "") {
		return errors.New("METRICS_URL and METRICS_TOKEN go together, and one of them is not set")
	}
	if len(c.HardwareServices) > 0 && c.MetricsToken == "" {
		return errors.New("HARDWARE_SERVICES needs METRICS_TOKEN: no service answers without it")
	}
	return nil
}

func getEnvOrDefault(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvIntOrDefault(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

func getEnvFloatOrDefault(key string, defaultVal float64) float64 {
	if val := os.Getenv(key); val != "" {
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return f
		}
	}
	return defaultVal
}

func getEnvDurationOrDefault(key string, defaultVal time.Duration) time.Duration {
	if val := os.Getenv(key); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			return d
		}
	}
	return defaultVal
}

func getEnvBoolOrDefault(key string, defaultVal bool) bool {
	if val := os.Getenv(key); val != "" {
		if b, err := strconv.ParseBool(val); err == nil {
			return b
		}
	}
	return defaultVal
}
