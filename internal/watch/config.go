package watch

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Service is one thing to watch: its name in the messages, and the address that
// answers 2xx while it is up.
type Service struct {
	Name string
	URL  string
}

// Config is the watcher's settings (cmd/watcher).
type Config struct {
	// Port for GET /health: PORT (Railway injects it), else 8086.
	Port string
	// Webhook is the Discord webhook's address (ALERT_WEBHOOK_URL). Who has it can post
	// there, so it is never logged.
	Webhook string
	// Services is WATCH_SERVICES: name=address, one a line (or with spaces between).
	Services []Service
	// MetricsURL and MetricsToken: the metrics proxy (METRICS_URL, METRICS_TOKEN). Without
	// them the watcher watches just the same.
	MetricsURL   string
	MetricsToken string

	LogLevel string
	LogJSON  bool
}

// LoadConfig reads the settings through getenv (os.Getenv in main). A watcher that
// couldn't tell anybody, or watches nothing, doesn't start.
func LoadConfig(getenv func(string) string) (Config, error) {
	get := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	c := Config{
		Port:     get("PORT", "8086"),
		Webhook:  get("ALERT_WEBHOOK_URL", ""),
		LogLevel: get("LOG_LEVEL", "info"),
		LogJSON:  get("LOG_JSON", "true") != "false",

		MetricsURL: get("METRICS_URL", ""), MetricsToken: get("METRICS_TOKEN", ""),
	}
	// Without its value: it is a secret.
	if u, err := url.Parse(c.Webhook); err != nil || u.Scheme != "https" || u.Host == "" {
		return c, errors.New("ALERT_WEBHOOK_URL has to be a webhook's https:// address")
	}
	seen := map[string]bool{}
	for _, part := range strings.Fields(getenv("WATCH_SERVICES")) {
		name, address, _ := strings.Cut(part, "=")
		u, err := url.Parse(address)
		if name == "" || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return c, fmt.Errorf("WATCH_SERVICES has %q, which is not name=http(s)://address", part)
		}
		if seen[name] {
			return c, fmt.Errorf("WATCH_SERVICES has %q twice", name)
		}
		seen[name] = true
		c.Services = append(c.Services, Service{Name: name, URL: address})
	}
	if len(c.Services) == 0 {
		return c, errors.New("WATCH_SERVICES names nothing to watch")
	}
	return c, nil
}
