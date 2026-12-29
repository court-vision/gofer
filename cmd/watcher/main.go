// Command watcher asks every service once a minute whether it is up, and tells Discord
// when one isn't. See internal/watch.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"

	"gofer/internal/logger"
	"gofer/internal/watch"
)

func main() {
	cfg, err := watch.LoadConfig(os.Getenv)
	if err != nil {
		os.Stderr.WriteString("Configuration error: " + err.Error() + "\n")
		os.Exit(1)
	}
	log := logger.Named("watcher", cfg.LogLevel, cfg.LogJSON)
	metrics.Start(metrics.Settings{Service: "watcher", URL: cfg.MetricsURL, Token: cfg.MetricsToken, Log: logger.Slog(log)})
	watcher := watch.New(cfg.Services, watch.NewDiscord(cfg.Webhook), log)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", watcher.Health)
	mux.HandleFunc("POST /hardware", metrics.ServeHardware())
	srv := &http.Server{Addr: ":" + cfg.Port, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal().Err(err).Msg("watcher server")
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	// Their names alone: an address is nobody's business here. The ops dashboard finds a service by its name.
	names := make([]string, len(cfg.Services))
	for i, service := range cfg.Services {
		names[i] = service.Name
	}
	log.Info().Str("port", cfg.Port).Strs("services", names).Msg("watcher starting")
	if err := watcher.Run(ctx); err != nil {
		// Railway then says that this service crashed, which reaches James another way.
		log.Fatal().Err(err).Msg("nobody can be told")
	}
	log.Info().Msg("watcher stopped")
	metrics.Stop(3 * time.Second)
	_ = srv.Close()
}
