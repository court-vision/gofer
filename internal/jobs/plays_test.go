package jobs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gofer/internal/config"
	"gofer/internal/pipeline"
	"gofer/internal/reporter"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/rs/zerolog"
)

func liveAnswer(due string) string {
	return `{"status":"success","message":"ok","data":{"pipeline_name":"live_game_stats","status":"success",` +
		`"sheet":{"game_date":"2026-12-11","written_at":null,"games":[],"lines":[]},"plays_due":` + due + `}}`
}

// dataPlatform records the plays it is asked for.
type dataPlatform struct {
	mu     sync.Mutex
	asked  []string
	hold   chan struct{} // the first call waits for it
	answer string
}

func (d *dataPlatform) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	switch r.URL.Path {
	case "/v1/internal/live-plays":
		d.mu.Lock()
		d.asked = append(d.asked, string(body))
		first := len(d.asked) == 1
		d.mu.Unlock()
		if first && d.hold != nil {
			<-d.hold
		}
		io.WriteString(w, d.answer)
	default:
		http.NotFound(w, r)
	}
}

func (d *dataPlatform) seen() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.asked)
}

// startPlays also returns how each run went, by what is measured of it.
func startPlays(t *testing.T, d *dataPlatform, changed func(string)) (*PlaysReader, func() []string) {
	t.Helper()
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	log := zerolog.New(io.Discard)
	cfg := &config.Config{DataPlatformURL: srv.URL, PipelineAuth: "t", RequestTimeout: 2 * time.Second}
	p := NewPlaysReader(pipeline.NewClient(cfg, log), reporter.New(log), changed, log)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	points, stop := metrics.Recording()
	t.Cleanup(stop)
	go p.Run(ctx)
	return p, func() (went []string) {
		for _, point := range points() {
			went = append(went, point.Metric+" "+*point.Subject+" "+string(point.Outcome))
		}
		return went
	}
}

func soon(t *testing.T, ok func() bool) {
	t.Helper()
	for i := 0; i < 400; i++ {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out")
}

// While one call runs, newer asks replace each other: only the newest is made,
// and the live-stats run that offers never waits.
func TestTheNewestAskIsMadeOnceTheCallIsBack(t *testing.T) {
	d := &dataPlatform{hold: make(chan struct{}), answer: `{"status":"success","message":"","data":{"changes":[],"unread":[]}}`}
	var mu sync.Mutex
	var handed []string
	p, runs := startPlays(t, d, func(a string) { mu.Lock(); defer mu.Unlock(); handed = append(handed, a) })
	given := func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(handed) }

	p.Offer(liveAnswer(`["0022600400"]`))
	soon(t, func() bool { return len(d.seen()) == 1 })
	p.Offer(liveAnswer(`["0022600400","0022600401"]`))
	p.Offer(liveAnswer(`["0022600401"]`))
	close(d.hold)
	soon(t, func() bool { return len(runs()) == 2 && len(given()) == 2 })

	asked := d.seen()
	want := `{"game_date":"2026-12-11","games":["0022600400"]} {"game_date":"2026-12-11","games":["0022600401"]}`
	if strings.Join(asked, " ") != want {
		t.Fatalf("asked %q", asked)
	}
	if got := runs(); !slices.Equal(got, []string{"job.run live-plays ok", "job.run live-plays ok"}) {
		t.Errorf("measured %q", got)
	}
	if got := given(); got[0] != d.answer {
		t.Fatalf("handed on %q", got)
	}
}

// The newest answer also says when nothing is due any more: an ask that waits is dropped.
func TestAnAskIsDroppedWhenNothingIsDueAnyMore(t *testing.T) {
	d := &dataPlatform{hold: make(chan struct{}), answer: `{"status":"success","message":"","data":{"changes":[],"unread":[]}}`}
	p, runs := startPlays(t, d, func(string) {})
	p.Offer(liveAnswer(`["0022600400"]`))
	soon(t, func() bool { return len(d.seen()) == 1 })
	p.Offer(liveAnswer(`["0022600400"]`))
	p.Offer(liveAnswer("null"))
	close(d.hold)
	soon(t, func() bool { return len(runs()) == 1 })
	time.Sleep(30 * time.Millisecond)
	if asked := d.seen(); len(asked) != 1 {
		t.Fatalf("asked %q", asked)
	}
}

func TestNothingDueIsNotAsked(t *testing.T) {
	d := &dataPlatform{answer: `{"status":"success"}`}
	p, _ := startPlays(t, d, func(string) {})
	for _, a := range []string{
		liveAnswer("null"), liveAnswer("[]"), `{"status":"success","data":{"quiet":true}}`, `not json`, ``,
		`{"status":"success","data":{"plays_due":["0022600400"]}}`, // no sheet: no night to ask for
	} {
		p.Offer(a)
	}
	time.Sleep(50 * time.Millisecond)
	if asked := d.seen(); asked != nil {
		t.Fatalf("asked %q", asked)
	}
}

// No game's file could be read: a 200 whose status is error. It is a run that
// failed, and there is nothing in it for the wire.
func TestPlaysNobodyCouldReadAreAFailure(t *testing.T) {
	d := &dataPlatform{answer: `{"status":"error","message":"0 plays","data":{"changes":[],"unread":["0022600400"]}}`}
	p, runs := startPlays(t, d, func(a string) { t.Errorf("handed on %q", a) })
	p.Offer(liveAnswer(`["0022600400"]`))
	soon(t, func() bool { return len(runs()) == 1 })
	if got := runs()[0]; got != "job.run live-plays failed" {
		t.Fatalf("measured %q", got)
	}
}
