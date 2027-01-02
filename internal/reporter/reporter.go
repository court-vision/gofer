// Package reporter says how each run of a job went: the metric job.run, which the clock and the flows both send to the
// metrics proxy. The ops dashboard draws the scheduler's timeline from it, and a job that keeps failing alerts.
package reporter

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/rs/zerolog"
)

var runs = metrics.New(metrics.Spec{
	Name: "job.run", About: "A run of a job that gofer started", Subject: "job", Unit: "ms",
	Alerts: []metrics.InARow{
		failing(9, "live-stats"),    // every five seconds while games are on: nine misses is 45 s
		failing(5, "live-games"),    // the day's games, asked for again each minute: until then the clock goes by the list it has
		failing(18, "live-plays"),   // on the same beat: a minute and a half without a play read, not a slow file
		failing(10, "night-prices"), // after each rerun of the engine: a miss costs the Model page one bar
		// One run an attempt, and a failed one is tried again within minutes
		// (team-looks: a look at a team, of all the teams' together)
		failing(5, "scheduled-pickups", "stream-lanes", "dime-asks", "settings", "team-looks"),
		failing(1, "came-in"), // whose team it is about, asked for up to two hours before it is a failed run
		// The flows' looks: one that isn't answered is tried again after 30 s, then a minute, two, four and every five
		failing(3, "availability", "daily-rankings", "data-quality", "day-turn", "dime-checkins", "engine-rerun", "late-scratch",
			"metrics-clean-up", "metrics-morning", "metrics-silence", "news", "news-claims", "player-profiles", "playoffs", "post-game",
			"pre-game", "preseason-market", "schedule-sync"),
		failing(2), // any other
	},
})

// failing is the alert for so many failed runs of a job in a row. One failed run is noise: the next one is the retry.
func failing(count int, jobs ...string) metrics.InARow {
	return metrics.InARow{Count: count, Subjects: jobs, Level: metrics.Critical, Title: "A job of gofer's keeps failing",
		Do: "Find it on the scheduler's timeline, on the dashboard's Data page: each failed run says what it was answered, and which " +
			"request to look for in the logs. If the service behind it is down, see its deploys on Railway."}
}

// Run is one run of a job: a call of the service that does the work.
type Run struct {
	Job     string
	At      time.Time // when it started
	Took    time.Duration
	Tries   int
	Request string // the X-Correlation-ID it was sent with, which the other side logs ("": of several calls, none was answered)
	Status  int    // of the last answer (0: there was none)
	Answer  string
	Err     error // nil: it went well

	// FromClock: the run was a clock tick (or a run by hand), or the read of a source
	// that a clock's beat set off in the flows, not one a timer of the flows set off.
	// Only these count for LastDone.
	FromClock bool
}

// Reporter notes the runs of one service.
type Reporter struct {
	log  zerolog.Logger
	done atomic.Int64 // LastDone, in nanoseconds since 1970 (0: never)
}

// New returns a Reporter that logs the runs that failed to log.
func New(log zerolog.Logger) *Reporter { return &Reporter{log: log} }

// LastDone is when a clock run last went well (zero: not yet). The flows say so on GET
// /working (internal/working), which the watcher asks: it stands still when the service
// hangs, no clock's beat reaches it, or the data platform doesn't answer. A run that a
// timer of the flows set off doesn't count, so it can't cover for clocks that have stopped.
func (r *Reporter) LastDone() time.Time {
	if at := r.done.Load(); at != 0 {
		return time.Unix(0, at)
	}
	return time.Time{}
}

// Report notes a run, and returns at once. What an answer or an error said goes to the
// log, under the request's id, and never into the metric.
func (r *Reporter) Report(run Run) {
	more := []metrics.More{metrics.On(run.Job), metrics.At(run.At), metrics.Took(run.Took)}
	about := map[string]any{}
	if run.Request != "" {
		about["request"] = run.Request
	}
	if run.Tries > 1 {
		about["tries"] = run.Tries
		more = append(more, metrics.Label("retried", "yes")) // a label, so that the timeline can ask for these runs alone
	}
	if len(about) > 0 {
		more = append(more, metrics.Detail(about))
	}
	if run.Status != 0 {
		more = append(more, metrics.Label("status", run.Status))
	}
	if run.Err == nil {
		if run.FromClock {
			r.done.Store(time.Now().UnixNano())
		}
		runs.OK(more...)
		return
	}
	why := run.why()
	r.log.Error().Err(run.Err).
		Str("job", run.Job).
		Str("correlation_id", run.Request).
		Str("why", why).
		Int("attempts", run.Tries).
		Int("status_code", run.Status).
		Dur("duration", run.Took).
		Msg("run_failed")
	runs.Failed(why, more...)
}

// code is one of our own error codes, as opposed to anything else somebody could put in their place.
var code = regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,39}$`)

// why is what went wrong, in words of ours.
func (run Run) why() string {
	var timed interface{ Timeout() bool }
	if errors.As(run.Err, &timed) && timed.Timeout() {
		return "timed out"
	}
	if run.Status == 0 {
		return "no answer"
	}
	var said struct {
		Status string `json:"status"`
		Code   string `json:"error_code"`
	}
	_ = json.Unmarshal([]byte(run.Answer), &said) // not in the envelope: it has neither
	why := "unreadable answer"
	switch {
	case run.Status < 200 || run.Status > 299:
		why = fmt.Sprintf("answered %d", run.Status)
	case said.Status == "error":
		why = "answered that it failed"
	}
	if code.MatchString(said.Code) {
		why += " " + said.Code
	}
	return why
}
