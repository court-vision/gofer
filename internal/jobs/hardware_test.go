package jobs

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"gofer/internal/addresses"
	"gofer/internal/scheduler"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/go-co-op/gocron/v2"
	"github.com/rs/zerolog"
)

// Every service in the list is asked at the same time, with the token, and one that doesn't
// take a look costs the others nothing.
func TestEveryServiceIsAskedWhatItTakes(t *testing.T) {
	both := make(chan struct{}, 2)
	answers := func(code int) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/hardware" || r.Header.Get("Authorization") != "Bearer secret" {
				t.Errorf("%s %s %q", r.Method, r.URL.Path, r.Header.Get("Authorization"))
			}
			if code == http.StatusNoContent { // these two wait for each other
				both <- struct{}{}
				for len(both) < 2 {
					time.Sleep(time.Millisecond)
				}
			}
			w.Header().Set("Location", "/elsewhere")
			w.WriteHeader(code)
		}))
		t.Cleanup(srv.Close)
		return srv.URL + "/hardware"
	}
	gone := httptest.NewServer(nil)
	gone.Close()
	points, stop := metrics.Recording()
	defer stop()

	job := Hardware([]addresses.Service{{Name: "api", URL: answers(204)}, {Name: "features", URL: answers(204)}, {Name: "notifier", URL: answers(401)},
		{Name: "live-wire", URL: answers(307)}, {Name: "moxie", URL: gone.URL}}, "secret", zerolog.New(io.Discard))
	err := job.Task.Run(t.Context())
	if err == nil {
		t.Fatal("three didn't take a look")
	}
	for _, name := range []string{"notifier", "live-wire", "moxie"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("%q leaves out %s", err, name)
		}
	}
	var said []string
	for _, p := range points() {
		if p.Metric != "hardware.asked" {
			continue // what this machine takes, where Linux says
		}
		one := *p.Subject + " " + string(p.Outcome)
		if p.Why != nil {
			one += " " + *p.Why
		}
		said = append(said, one)
	}
	slices.Sort(said)
	if want := []string{"api ok", "features ok", "live-wire failed answered 307", "moxie failed no answer", "notifier failed answered 401"}; !slices.Equal(said, want) {
		t.Errorf("%q", said)
	}
}

func TestTheHardwareClock(t *testing.T) {
	job := Hardware(nil, "secret", zerolog.New(io.Discard))
	if !job.Aside {
		t.Error("it would tell the watcher that the clock's real work gets done")
	}
	if err := job.Task.Run(t.Context()); err != nil { // the clock's own
		t.Error(err)
	}
	if err := scheduler.New(zerolog.New(io.Discard)).Register(job); err != nil {
		t.Fatal(err)
	}
	cron := gocron.NewDefaultCron(job.WithSeconds)
	at := time.Date(2026, time.December, 29, 23, 57, 0, 0, time.UTC)
	if err := cron.IsValid(job.Schedule, time.UTC, at); err != nil {
		t.Fatal(err)
	}
	if next := cron.Next(at); !next.Equal(at.Add(3 * time.Minute)) {
		t.Errorf("next at %s", next)
	}
}
