package flows

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"gofer/internal/ingress"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/metrics"
	"github.com/rs/zerolog"
)

// metricsTimers is the metrics proxy's list, which comes without the services' envelope.
func metricsTimers(timers ...metrics.Timer) bare {
	if timers == nil {
		timers = []metrics.Timer{}
	}
	raw, _ := json.Marshal(metrics.Timers{Timers: timers})
	return bare(raw)
}

func jobDone(did string, in time.Duration) bare {
	raw, _ := json.Marshal(metrics.JobDone{Did: did, DueAt: *soon(in)})
	return bare(raw)
}

// The metrics proxy's jobs get their times from its own list, and run like any job of the calendar.
func metricsEndToEnd(t *testing.T, proxy, platform *fakeBackend) {
	cleanUp, morning, silence := metrics.RunJobPath(cleanUpJob), metrics.RunJobPath(warningsJob), metrics.RunJobPath(silenceJob)
	proxy.answers(cleanUp, http.StatusBadGateway, jobDone("1 day gone", 24*time.Hour))
	proxy.answers(morning, jobDone("nothing to send", 24*time.Hour))
	proxy.answers(silence, jobDone("nothing has gone silent", 26*time.Hour))
	proxy.answers(metrics.ReadTimersPath(), http.StatusServiceUnavailable, metricsTimers(
		metrics.Timer{Job: metrics.JobMetricsCleanUp, DueAt: time.Now().UTC()},
		metrics.Timer{Job: metrics.JobMetricsMorning, DueAt: *soon(time.Hour)},
		metrics.Timer{Job: metrics.JobMetricsSilence, DueAt: time.Now().UTC()},
		metrics.Timer{Job: "not-its-own", DueAt: *soon(time.Hour)}), metricsTimers())
	if !AskToRestore(t.Context(), ingress.New(ingressAt, testToken), []string{metricsKey}, zerolog.Nop()) {
		t.Fatal("restore was refused")
	}
	held := func(job string) time.Duration { return dueIn(stateOf(t, backend.CalendarObject, job)) }
	waitUntil(t, "the clean-up tried again, and timed for tomorrow", func() bool {
		return len(proxy.askedOf(cleanUp)) == 2 && held(cleanUpJob) > 23*time.Hour
	})
	waitUntil(t, "the morning's email timed", func() bool { return held(warningsJob) > 50*time.Minute })
	waitUntil(t, "the look for silence timed for when it said", func() bool { return held(silenceJob) > 25*time.Hour })
	waitUntil(t, "the list read twice, and let go", func() bool {
		return len(proxy.askedOf(metrics.ReadTimersPath())) == 3 && len(stateOf(t, TimersObject, metricsKey)) == 0
	})
	if s := stateOf(t, backend.CalendarObject, "not-its-own"); len(s) != 0 {
		t.Fatalf("the proxy timed a job that isn't one of its own: %v", s)
	}
	if sent := len(proxy.askedOf(morning)); sent != 0 {
		t.Fatalf("the morning's email was asked for %d times before its hour", sent)
	}
	waitUntil(t, "the clean-up reported under its own name", func() bool { return reported(t, platform)[cleanUpJob] == "success 200" })
}

// leaveCleanUpTimed has the clean-up hold a timer that comes due once the proxy's address is gone.
func leaveCleanUpTimed(t *testing.T, proxy *fakeBackend) {
	proxy.answers(metrics.RunJobPath(cleanUpJob), jobDone("nothing to drop", 24*time.Hour))
	proxy.answers(metrics.ReadTimersPath(), metricsTimers(metrics.Timer{Job: metrics.JobMetricsCleanUp, DueAt: *soon(4 * time.Second)}), metricsTimers())
	AskToRestore(t.Context(), ingress.New(ingressAt, testToken), []string{metricsKey}, zerolog.Nop())
	waitUntil(t, "the clean-up timed", func() bool {
		s := stateOf(t, backend.CalendarObject, cleanUpJob)
		return s["timer"] != "" && dueIn(s) < 10*time.Second
	})
}
