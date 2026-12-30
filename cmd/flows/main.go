// Command flows serves the durable flows to Restate (Backboard row
// restate-flows): its own Railway service, built from this repo with
// RAILWAY_DOCKERFILE_PATH=Dockerfile.flows. Restate calls it; it polls nothing
// and holds nothing between calls (each object's state is Restate's). See
// internal/flows.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gofer/internal/flows"
	"gofer/internal/ingress"
	"gofer/internal/logger"
	"gofer/internal/wire"
	"gofer/internal/working"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/restatedev/sdk-go/server"
)

func main() {
	cfg, err := flows.LoadConfig(os.Getenv)
	if err != nil {
		os.Stderr.WriteString("Configuration error: " + err.Error() + "\n")
		os.Exit(1)
	}
	log := logger.Named("flows", cfg.LogLevel, cfg.LogJSON)
	metrics.Start(metrics.Settings{Service: "flows", URL: cfg.MetricsURL, Token: cfg.MetricsToken, Log: logger.Slog(log)})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	services := flows.Connect(cfg, log)
	// The open pages hear of a league's new version off the looks' path: a look only hands it over. It goes on
	// until the last look is done.
	tellCtx, stopTelling := context.WithCancel(context.Background())
	defer stopTelling()
	switch {
	case !cfg.Leagues:
	case cfg.LiveWireURL != "" && cfg.LiveWireToken != "":
		fwd := wire.NewForwarder(cfg.LiveWireURL, cfg.LiveWireToken, log)
		go fwd.Run(tellCtx)
		services.TellPages = fwd.OfferLeague
	default:
		log.Warn().Str("event", "live_wire_off").Msg("LIVE_WIRE_URL and LIVE_WIRE_TOKEN are not both set: open pages are not told when a league has changed")
	}
	endpoint := server.NewRestate()
	for _, object := range services.Objects() {
		endpoint = endpoint.Bind(object)
	}
	if cfg.LogJSON {
		// The SDK's own lines (each invocation handled, retried, ended) as JSON too; replays stay quiet.
		endpoint = endpoint.WithLogger(slog.NewJSONHandler(os.Stdout, nil), true)
	}
	// Restate signs each request it sends (request identity); with its public
	// key set, a request anyone else sends on the private network is refused
	// (401) before any handler runs. Only Railway's health check is served
	// unsigned. The config requires the key; "off" is for a local run.
	if cfg.Unsigned {
		log.Warn().Msg("RESTATE_IDENTITY_KEYS=off: requests are served without checking they come from Restate")
	} else {
		endpoint = endpoint.WithIdentityV1(cfg.IdentityKeys...)
	}
	handler, err := endpoint.Handler()
	if err != nil {
		log.Fatal().Err(err).Msg("flows handler")
	}
	// GET /working is for the watcher, unsigned like Railway's health check: 503 once no
	// source has been read for a while, which /health doesn't tell. POST /hardware is the
	// clock's to call, with the metrics proxy's token.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /working", working.Handler(services.LastRead))
	mux.HandleFunc("POST /hardware", metrics.ServeHardware())
	mux.Handle("/", handler)
	srv := flows.HTTPServer("[::]:"+cfg.Port, mux)

	// Registration is a startup step, three minutes at most. A build Restate
	// never listed can't serve anything, so when it runs out the process exits
	// with an error and Railway starts it again (its restart policy), rather than
	// looking healthy. With no admin address there is nothing to register with.
	// Once registered, it has the timers the database calls for set again
	// (flows.Timers): the one thing it starts by itself.
	unregistered := make(chan struct{})
	if cfg.AdminURL != "" {
		go func() {
			regCtx, done := context.WithTimeout(ctx, 3*time.Minute)
			defer done()
			registered := flows.Register{
				AdminURL: cfg.AdminURL,
				SelfURL:  cfg.SelfURL,
				Want:     services.Served(),
				Log:      log,
				First:    2 * time.Second,
				Every:    5 * time.Second,
				Attempts: 36,
			}.Run(regCtx)
			switch {
			case registered:
				flows.AskToRestore(ctx, ingress.New(cfg.IngressURL, cfg.Token), flows.TimerLists, log)
			case ctx.Err() == nil:
				close(unregistered)
			}
		}()
	}

	go func() {
		log.Info().Str("port", cfg.Port).Str("backend", cfg.BackendURL).
			Str("data_platform", cfg.DataPlatformURL).Str("features", cfg.FeaturesURL).Bool("leagues", cfg.Leagues).Str("self", cfg.SelfURL).Msg("flows starting")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal().Err(err).Msg("flows server")
		}
	}()

	code := 0
	select {
	case <-ctx.Done():
		log.Info().Msg("shutdown signal received")
	case <-unregistered:
		log.Error().Msg("restate never listed this build: exiting so it starts again")
		code = 1
	}
	// A handler in flight gets 30 s to finish; Restate retries any that doesn't, on the next build (see internal/flows).
	shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		log.Error().Err(err).Msg("flows shutdown")
	}
	metrics.Stop(3 * time.Second)
	log.Info().Msg("flows stopped")
	if code != 0 {
		cancel()
		os.Exit(code)
	}
}
