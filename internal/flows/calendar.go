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
//
// Some are served by a setting of their own (Serving): pre-game with the sources, without
// which the clock runs it, and the metrics proxy's three with its address. A time that was
// held for one before its setting went is let go when it comes.
type Calendar struct {
	DataPlatform *DataPlatform
	Backend      *Backend
	Metrics      *Metrics // nil: its jobs aren't served
	Serving      Serving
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
	if served, _ := c.Serving.takes(backend.CalendarObject, restate.Key(ctx)); !served {
		return backend.Told{}, nil // the clock runs it, or nobody
	}
	return c.timer().told(ctx, why)
}

// Fire runs the job, and times the next.
func (c Calendar) Fire(ctx restate.ObjectContext, _ restate.Void) (restate.Void, error) {
	switch restate.Key(ctx) {
	case preGameJob, warningsJob, cleanUpJob, silenceJob:
		if served, err := c.stillServed(ctx); err != nil || !served {
			return restate.Void{}, err
		}
	}
	answered, err := looker{timer: c.timer(), call: c.run, serving: c.Serving, marks: true}.run(ctx)
	if err != nil || !answered || restate.Key(ctx) != dayTurnJob {
		return restate.Void{}, err
	}
	for _, list := range c.Serving.lists() {
		restate.ObjectSend(ctx, TimersObject, list, restoreHandler).Send(restate.Void{})
	}
	return restate.Void{}, nil
}

// stillServed says whether a job with a setting of its own is run here, and has the object
// forget it when it isn't: the timer was set before the setting went. Journaled, so that a
// look which the setting changes under goes on as it began.
func (c Calendar) stillServed(ctx restate.ObjectContext) (bool, error) {
	served, err := restate.Run(ctx, func(restate.RunContext) (bool, error) {
		served, _ := c.Serving.takes(backend.CalendarObject, restate.Key(ctx))
		return served, nil
	}, restate.WithName("served"))
	if err != nil || served {
		return served, err
	}
	if mine, err := c.timer().took(ctx); err != nil || !mine {
		return false, err // another timer is held, whose own fire does this
	}
	restate.ClearAll(ctx)
	ctx.Log().Info("let go of a timer: this job isn't run here any more", "object", backend.CalendarObject, "key", restate.Key(ctx))
	return false, nil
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
		if c.Metrics == nil { // the settings went after this fire began: with no next time, the object forgets the job
			return dataplatform.LookAnswer{Did: "not run here any more"}, nil
		}
		done, err := c.Metrics.RunJob(ctx, job)
		if err != nil {
			return dataplatform.LookAnswer{}, err
		}
		return dataplatform.LookAnswer{Did: done.Did, DueAt: &done.DueAt}, nil
	}
	return c.DataPlatform.LookAtCalendar(ctx, job, look)
}
