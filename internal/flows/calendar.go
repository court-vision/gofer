package flows

import (
	"context"
	"fmt"
	"slices"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/court-vision/typestry/go/metrics"
	restate "github.com/restatedev/sdk-go"
)

// Calendar is a job that comes round by the calendar, keyed by its name. Each look
// runs the job and says when it comes round next: tomorrow, or for one that has
// a season (the playoffs, the draft market) the day that season opens, so none
// is called to find that it has nothing to do.
//
// The jobs are the data platform's: day-turn (the fantasy day turning at 3 AM ET:
// the engine prices the new day, whose morning and night get their times),
// data-quality, preseason-market, playoffs, and pre-game, which comes round when the
// next team's daily actions or lineup alert falls due. One is the backend's,
// question-retention, which redacts its questions' old texts. A job added to the data
// platform's needs nothing here: its first time comes with the timers read at
// startup (timers.go). Three are the metrics proxy's (the repo moxie): metrics-morning, its
// one email with the warnings nobody has heard of yet; metrics-clean-up, which lets go of
// the points of days too long ago; and metrics-silence, which looks for what no longer runs.
// That one is due when the first silence can be too long, and has no time while no metric
// has a rule for it.
//
// look is the backend's word that something a job rests on has changed (a team was
// added, which pre-game doesn't know yet), so it looks now.
//
// Once a day has turned, the timers are read back from the database, as they are when
// this service starts: a row whose word got lost, or that was changed by hand, waits for
// that at most.
type Calendar struct {
	DataPlatform *DataPlatform
	Backend      *Backend
	Metrics      *Metrics
	Retry        Retry // after a look that wasn't answered
}

const (
	dayTurnJob   = "day-turn"
	preGameJob   = "pre-game"
	retentionJob = "question-retention" // the backend's

	// The metrics proxy's
	warningsJob = string(metrics.JobMetricsMorning)
	cleanUpJob  = string(metrics.JobMetricsCleanUp)
	silenceJob  = string(metrics.JobMetricsSilence)
)

// CalendarHandlers is every handler the object serves.
var CalendarHandlers = append(slices.Clone(backend.CalendarCommands), lookHandlers...)

func (c Calendar) timer() timer { return timer{object: backend.CalendarObject, retry: c.Retry} }

// Definition is what the flows service serves.
func (c Calendar) Definition() restate.ServiceDefinition {
	return restate.NewObject(backend.CalendarObject,
		restate.WithDocumentation("A job that comes round by the calendar, keyed by its name: runs it at its time, and "+
			"times the next."),
		persistent,
	).
		Handler(backend.CalendarLookCommand, restate.NewObjectHandler(c.Look)).
		Handler(fireHandler, restate.NewObjectHandler(c.Fire, lookOptions(calendarTimeout)...)).
		Handler(timeHandler, restate.NewObjectHandler(c.timer().Time, restate.WithIngressPrivate(true)))
}

// Look has the job look now rather than at the timer's time.
func (c Calendar) Look(ctx restate.ObjectContext, why backend.Look) (backend.Told, error) {
	if err := checkCommand(ctx, c.Backend.Token, backend.CalendarObject, backend.CalendarLookCommand); err != nil {
		return backend.Told{}, err
	}
	return c.timer().told(ctx, why)
}

// Fire runs the job, and times the next.
func (c Calendar) Fire(ctx restate.ObjectContext, _ restate.Void) (restate.Void, error) {
	switch restate.Key(ctx) {
	case preGameJob, warningsJob, cleanUpJob:
		// A step of the build before the event bus went, which asked whether the job was run here. A look that
		// a deploy cuts off is replayed on the other build, either way, and needs the same steps there. It goes
		// once that build is no longer one to go back to.
		if _, err := restate.Run(ctx, func(restate.RunContext) (bool, error) { return true, nil }, restate.WithName("served")); err != nil {
			return restate.Void{}, err
		}
	}
	answered, err := looker{timer: c.timer(), call: c.run, marks: true}.run(ctx)
	if err != nil || !answered || restate.Key(ctx) != dayTurnJob {
		return restate.Void{}, err
	}
	for _, list := range TimerLists {
		restate.ObjectSend(ctx, TimersObject, list, restoreHandler).Send(restate.Void{})
	}
	return restate.Void{}, nil
}

// run calls the service whose job it is.
func (c Calendar) run(ctx context.Context, job string, look dataplatform.Look) (dataplatform.LookAnswer, error) {
	switch job {
	case retentionJob:
		swept, err := c.Backend.RedactOldQuestions(ctx)
		if err != nil {
			return dataplatform.LookAnswer{}, err
		}
		return dataplatform.LookAnswer{Did: fmt.Sprintf("%d old questions redacted", swept.Redacted), DueAt: &swept.DueAt}, nil
	case warningsJob, cleanUpJob, silenceJob:
		done, err := c.Metrics.RunJob(ctx, job)
		if err != nil {
			return dataplatform.LookAnswer{}, err
		}
		return dataplatform.LookAnswer{Did: done.Did, DueAt: &done.DueAt}, nil
	}
	return c.DataPlatform.LookAtCalendar(ctx, job, look)
}
