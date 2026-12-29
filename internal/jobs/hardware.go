package jobs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"gofer/internal/addresses"
	"gofer/internal/scheduler"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/rs/zerolog"
)

// hardwareClock is how often every service says what it takes. Nothing else goes by it, so
// more often is a change here alone.
const hardwareClock = "*/5 * * * *"

// hardwareTimeout is how long one service has to answer. It reads two small files, but for
// the data platform's call that has Postgres read them.
const hardwareTimeout = 10 * time.Second

// hardwareAsked says whether each service still answers. One that is down for a while is
// the watcher's to tell of, so this has a rule for what stays wrong: an hour of it.
var hardwareAsked = metrics.New(metrics.Spec{
	Name: "hardware.asked", Subject: "service", Unit: "ms",
	About: "A service that the clock asked to measure the memory and processor it takes. Its value is how long the answer took",
	Alerts: []metrics.InARow{{Count: 12, Level: metrics.Warning, Title: "A service doesn't say what memory and processor it takes",
		Do: "Look at the reason. 401: its METRICS_TOKEN isn't the clock's. 404: its build has no route POST /hardware, or its address in the " +
			"clock's HARDWARE_SERVICES is wrong. No answer: the address is wrong, or the service is down, which the watcher tells of too."}},
})

// Hardware is the job that has every service measure what it takes of its machine: the clock
// itself, and those in the clock's HARDWARE_SERVICES, whose addresses are of the route
// POST /hardware that the metrics client gives a service (the repo moxie). Each pushes its
// own numbers. This keeps none, and tries nothing twice: the next reading isn't far off.
func Hardware(services []addresses.Service, token string, log zerolog.Logger) scheduler.JobDef {
	return scheduler.JobDef{
		Name:      "hardware",
		Schedule:  hardwareClock,
		Singleton: true,
		Timeout:   2 * hardwareTimeout,
		Aside:     true, // it needs neither the data platform nor Restate, which the watcher hears of through /working
		Task:      askHardware{services: services, token: token, log: log.With().Str("job", "hardware").Logger()},
	}
}

type askHardware struct {
	services []addresses.Service
	token    string
	log      zerolog.Logger
}

func (a askHardware) Name() string { return "hardware" }

// Run asks them all at once. Its error names those that didn't take a look.
func (a askHardware) Run(ctx context.Context) error {
	metrics.Hardware()
	client := &http.Client{
		Timeout: hardwareTimeout,
		// A connection of its own each time: one left open would be to a container that a deploy has replaced
		Transport: &http.Transport{DisableKeepAlives: true},
		// Follows nothing: the token would go along to wherever it is sent
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	failed := make(chan string, len(a.services))
	for _, service := range a.services {
		go func() { failed <- a.ask(ctx, client, service) }()
	}
	var silent []string
	for range a.services {
		if name := <-failed; name != "" {
			silent = append(silent, name)
		}
	}
	if len(silent) > 0 {
		return fmt.Errorf("no reading from %s", strings.Join(silent, ", "))
	}
	return nil
}

// ask has one service take a look, and returns its name if it didn't.
func (a askHardware) ask(ctx context.Context, client *http.Client, service addresses.Service) string {
	start := time.Now()
	err := post(ctx, client, service.URL, a.token)
	if err == nil {
		hardwareAsked.OK(metrics.On(service.Name), metrics.Took(time.Since(start)))
		return ""
	}
	a.log.Warn().Err(err).Str("service", service.Name).Msg("hardware_not_measured")
	why := "no answer" // a point holds fixed words, and what went wrong with a call has its address in it
	var other status
	if errors.As(err, &other) {
		why = other.Error()
	}
	hardwareAsked.Failed(why, metrics.On(service.Name))
	return service.Name
}

// status is an answer that isn't a yes.
type status int

func (s status) Error() string { return fmt.Sprintf("answered %d", int(s)) }

func post(ctx context.Context, client *http.Client, url, token string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return status(resp.StatusCode)
	}
	return nil
}
