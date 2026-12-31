package reporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/rs/zerolog"
)

// measured is the points of what do reports, and what it logs.
func measured(t *testing.T, do func(r *Reporter)) ([]metrics.Point, string) {
	t.Helper()
	points, stop := metrics.Recording()
	defer stop()
	var logs bytes.Buffer
	do(New(zerolog.New(&logs)))
	return points(), logs.String()
}

func TestARunThatWentWell(t *testing.T) {
	began := time.Now().Add(-time.Minute).UTC()
	points, logs := measured(t, func(r *Reporter) {
		r.Report(Run{Job: "live-stats", At: began, Took: 245 * time.Millisecond, Tries: 2, Request: "r-1", Status: 200, Answer: `{"status":"success"}`})
	})
	if len(points) != 1 || logs != "" {
		t.Fatalf("%d points, logged %q", len(points), logs)
	}
	p := points[0]
	if p.Metric != "job.run" || *p.Subject != "live-stats" || p.Outcome != "ok" || p.Why != nil || *p.Value != 245 || !p.At.Equal(began) ||
		p.Labels["status"] != "200" || p.Labels["retried"] != "yes" || string(p.Detail) != `{"request":"r-1","tries":2}` {
		t.Fatalf("measured %+v, detail %s", p, p.Detail)
	}
}

// What is wrong is said in words of ours. What the other side said is in the log, by the request's id.
func TestWhyARunFailed(t *testing.T) {
	refused := &url.Error{Op: "Post", URL: "http://data-platform", Err: errors.New("connection refused")}
	slow := &url.Error{Op: "Post", URL: "http://data-platform", Err: context.DeadlineExceeded}
	said := errors.New("Victor Wembanyama's row broke it")
	for want, run := range map[string]Run{
		"no answer":               {Err: fmt.Errorf("failed to trigger endpoint: %w", refused)},
		"timed out":               {Err: fmt.Errorf("failed to trigger endpoint: %w", slow)},
		"answered 502":            {Status: 502, Answer: "<html>", Err: said},
		"answered 503 DB_DOWN":    {Status: 503, Answer: `{"status":"error","error_code":"DB_DOWN","message":"secret"}`, Err: said},
		"answered 500":            {Status: 500, Answer: `{"error_code":"Wembanyama, Victor"}`, Err: said},
		"answered that it failed": {Status: 200, Answer: `{"status":"error","message":"Wembanyama"}`, Err: said},
		"unreadable answer":       {Status: 200, Answer: `{"data":null}`, Err: said},
	} {
		run.Job, run.Request, run.Tries = "post-game", "r-2", 1
		points, logs := measured(t, func(r *Reporter) { r.Report(run) })
		if len(points) != 1 || points[0].Outcome != "failed" || *points[0].Why != want || string(points[0].Detail) != `{"request":"r-2"}` {
			t.Errorf("want %q, measured %+v", want, points)
		}
		if _, status := points[0].Labels["status"]; status != (run.Status != 0) {
			t.Errorf("%s: labels %v", want, points[0].Labels)
		}
		if _, retried := points[0].Labels["retried"]; retried {
			t.Errorf("%s: it was tried once, labels %v", want, points[0].Labels)
		}
		if raw, _ := json.Marshal(points); strings.Contains(string(raw), "embanyama") || strings.Contains(string(raw), "secret") {
			t.Errorf("%s: what was said is in the point: %s", want, raw)
		}
		var line struct{ Job, Error, Why, Message string }
		if err := json.Unmarshal([]byte(logs), &line); err != nil || line.Job != "post-game" || line.Error != run.Err.Error() ||
			line.Why != want || line.Message != "run_failed" || !strings.Contains(logs, `"correlation_id":"r-2"`) {
			t.Errorf("%s: logged %s", want, logs)
		}
	}
}

// Only a clock's run that went well counts.
func TestLastDone(t *testing.T) {
	measured(t, func(r *Reporter) {
		r.Report(Run{Job: "live-stats", Err: errors.New("down"), FromClock: true})
		r.Report(Run{Job: "post-game", Status: 200})
		if at := r.LastDone(); !at.IsZero() {
			t.Fatalf("LastDone = %s before a clock's run went well, want never", at)
		}
		before := time.Now()
		r.Report(Run{Job: "live-stats", Status: 200, FromClock: true})
		if at := r.LastDone(); at.Before(before) || at.After(time.Now()) {
			t.Fatalf("LastDone = %s, want just now", at)
		}
	})
}
