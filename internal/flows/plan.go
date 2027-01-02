package flows

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// A night's and a morning's pipelines, and those of a past night that somebody wants to have again
// (backfill/2026-12-20), run by three objects that know none of them by name:
//
//	Plan/night/2026-12-28                      reads what there is to run and has each of it run once those
//	                                           before it are done, until all are or the plan closes
//	Pipeline/night/2026-12-28/team_stats       has one of them run, waits, and has it run again
//	Queue/night                                makes the call: one at a time for each kind of plan
//
// The data platform says what a pipeline needs, how a run of it went, and when its source has what it
// waits for. Everything else is here: the order, the waiting, how long after a failure one is run again and
// when that stops. Nothing works out what is due next. Each pipeline has a call of its own, which sleeps
// until its next run, and Restate wakes it. So one that fails for hours holds up only what comes after it.
//
// These calls live for as long as the plan is open: a night's for four hours or so, a morning's for a day
// if need be. Their steps are never changed in place (README, "Deploys").
//
// A night's plan gets its time from the night itself (night.go), and a morning's from the calendar and the list of
// times. A backfill is started by a command of the data platform's.

const (
	PlanObject     = dataplatform.PlanObject
	PipelineObject = "Pipeline"
	QueueObject    = "Queue"
)

const runHandler = "run"

// The lists there are, by the data platform's names.
const (
	nightPlan    = "night"
	morningPlan  = "morning"
	backfillPlan = "backfill"
)

// The handlers each object serves.
var (
	PlanHandlers     = append(slices.Clone(dataplatform.PlanCommands), lookHandlers...)
	PipelineHandlers = []string{runHandler}
	QueueHandlers    = []string{runHandler}
)

// Waits is how long a pipeline waits to be run again: the one place that says so. Zero means the defaults.
type Waits struct {
	Again time.Duration // it failed, or its source doesn't have it yet and nobody knows when
	Busy  time.Duration // another run of it was going
	Lost  Retry         // the data platform didn't answer
}

const (
	defaultAgain = 15 * time.Minute
	defaultBusy  = 2 * time.Minute
)

// Ours, beside the data platform's four words for how a run went.
const (
	lost    dataplatform.Outcome = "lost"      // nobody answered for it
	going   dataplatform.Outcome = "under_way" // it is being seen to, and hasn't come to anything yet
	tooLate dataplatform.Outcome = "too_late"  // the plan closed before its turn came: it wasn't run
)

// State keys of a plan, for anyone who asks in Restate's UI why a pipeline didn't run.
const (
	closedKey    = "closed"    // it was seen through, or stopped: no time starts it again, only a command does
	pipelinesKey = "pipelines" // what each comes to, by name (Ended)
	lastKey      = "last"      // of a Pipeline: its last run (Ended)
)

// Ended is how a pipeline stands: its last run, and when the next is.
type Ended struct {
	Outcome dataplatform.Outcome `json:"outcome"`
	Said    string               `json:"said"`
	Next    *time.Time           `json:"next,omitzero"`
}

// Plan is what a night, a morning or a backfill has to run, keyed by the list's name and its date.
type Plan struct {
	DataPlatform *DataPlatform
	Waits        Waits
}

func (p Plan) timer() timer { return timer{object: PlanObject, retry: p.Waits.Lost} }

// Definition is what the flows service serves.
func (p Plan) Definition() restate.ServiceDefinition {
	return restate.NewObject(PlanObject,
		restate.WithDocumentation("The pipelines of a night or a morning, keyed by the list's name and its date "+
			"(night/2026-12-28): each is run once those before it are done, until all are or the plan closes. "+
			"backfill/2026-12-20 is a past night's, run again."),
		persistent,
	).
		Handler(dataplatform.PlanStartCommand, restate.NewObjectHandler(p.Start)).
		Handler(fireHandler, restate.NewObjectHandler(p.Fire, restate.WithIngressPrivate(true))).
		Handler(timeHandler, restate.NewObjectHandler(p.Time, restate.WithIngressPrivate(true)))
}

// Start runs the plan from the beginning now, also one that has closed. It has to be signed: a plan is an hour of
// calls to the NBA and ESPN. One that comes while the plan is under way waits for it here, and runs it once more.
// Several that wait together get one run between them: it begins after the last of them was asked for.
func (p Plan) Start(ctx restate.ObjectContext, said dataplatform.StartPlan) (dataplatform.Taken, error) {
	if err := checkCommand(ctx, p.DataPlatform.Token, PlanObject, dataplatform.PlanStartCommand); err != nil {
		return dataplatform.Taken{}, err
	}
	restate.Clear(ctx, closedKey)
	restate.Clear(ctx, pipelinesKey)
	due, err := p.timer().now(ctx)
	if err != nil {
		return dataplatform.Taken{}, err
	}
	ctx.Log().Info("asked to start", "key", restate.Key(ctx), "why", said.Why)
	return dataplatform.Taken{DueAt: &due}, nil
}

// Time holds a timer for the plan, unless it has closed. One that comes while the plan is under way waits
// for it here, and finds it closed.
func (p Plan) Time(ctx restate.ObjectContext, due Due) (restate.Void, error) {
	if closed, err := restate.Get[bool](ctx, closedKey); err != nil || closed {
		return restate.Void{}, err
	}
	return p.timer().Time(ctx, due)
}

// Fire reads the plan and sees it through. It is the one call that does: it ends when the plan has closed.
func (p Plan) Fire(ctx restate.ObjectContext, _ restate.Void) (restate.Void, error) {
	void := restate.Void{}
	if mine, err := p.timer().took(ctx); err != nil || !mine {
		return void, err
	}
	name, date, _ := strings.Cut(restate.Key(ctx), "/")
	read, unanswered := once(ctx, "read", func(rc context.Context) (dataplatform.PlanAnswer, error) {
		return p.DataPlatform.ReadPlan(rc, name, date)
	})
	if unanswered != nil {
		return void, p.timer().next(ctx, nil, unanswered)
	}
	ctx.Log().Info("read the plan", "key", restate.Key(ctx), "said", read.Said)
	if read.Plan == nil {
		at, err := clock(ctx)
		if err != nil {
			return void, p.timer().next(ctx, nil, err)
		}
		later := at.Add(cmp.Or(p.Waits.Again, defaultAgain))
		return void, p.timer().next(ctx, cmp.Or(read.Until, &later), nil)
	}
	if len(read.Plan.Steps) == 0 {
		return void, p.timer().next(ctx, nil, nil) // nothing is kept of it: a game may yet be moved to the night
	}
	restate.Clear(ctx, missedKey)
	restate.Clear(ctx, dueKey)
	came, err := p.see(ctx, *read.Plan)
	restate.Set(ctx, closedKey, true) // also when it was cancelled: a time that waits behind this call, or comes later, leaves it so
	if err != nil {
		return void, p.timer().next(ctx, nil, err)
	}
	_, err = restate.Run(ctx, func(restate.RunContext) (restate.Void, error) {
		reportClosed(name, date, came)
		return restate.Void{}, nil
	}, restate.WithName("report"))
	return void, err
}

// started is one pipeline that a call of its own sees to.
type started struct {
	step dataplatform.PlanStep
	call restate.ResponseFuture[dataplatform.RunAnswer]
}

// see has every pipeline of the plan run, and says what each came to. It fails only when it is cancelled.
//
// What it does next hangs on nothing but the plan and the answers, in the order they came, so that a
// replay does the same.
func (p Plan) see(ctx restate.ObjectContext, plan dataplatform.Plan) (map[string]Ended, error) {
	came := map[string]Ended{}
	var under []started
	start := func(step dataplatform.PlanStep) {
		again := came[step.Pipeline].Outcome == dataplatform.OutcomeDone
		if !again { // what was stored once stays stored
			came[step.Pipeline] = Ended{Outcome: going, Next: step.NotBefore}
		}
		under = append(under, started{step, restate.Object[dataplatform.RunAnswer](ctx, PipelineObject, restate.Key(ctx)+"/"+step.Pipeline, runHandler).
			RequestFuture(Errand{Step: step, ClosesAt: plan.ClosesAt, Again: again})})
	}
	var waiting []dataplatform.PlanStep
	alarms := map[string]restate.AfterFuture{} // when a step goes ahead without those it comes after
	alone := map[string]bool{}                 // it does
	join := func(steps []dataplatform.PlanStep) {
		for _, step := range steps {
			if step.WithoutThemAt != nil {
				alarms[step.Pipeline] = restate.After(ctx, until(*step.WithoutThemAt))
			}
			waiting = append(waiting, step)
		}
	}
	join(plan.Steps)
	for {
		var held []dataplatform.PlanStep
		for _, step := range waiting {
			if alone[step.Pipeline] || !slices.ContainsFunc(step.After, func(before string) bool { return came[before].Outcome != dataplatform.OutcomeDone }) {
				start(step)
			} else {
				held = append(held, step)
				came[step.Pipeline] = Ended{Outcome: dataplatform.OutcomeNotReady, Said: "waits for " + strings.Join(step.After, ", "), Next: step.WithoutThemAt}
			}
		}
		waiting = held
		restate.Set(ctx, pipelinesKey, came)

		var futures []restate.Future
		for _, one := range under {
			futures = append(futures, one.call)
		}
		for _, step := range waiting {
			if alarm := alarms[step.Pipeline]; alarm != nil {
				futures = append(futures, alarm)
			}
		}
		if len(futures) == 0 {
			return came, nil // all are done, or have given up, or come after one that has
		}
		first, err := restate.WaitFirst(ctx, futures...)
		if err != nil {
			return came, err
		}
		if i := slices.IndexFunc(waiting, func(step dataplatform.PlanStep) bool {
			alarm := alarms[step.Pipeline]
			return alarm != nil && restate.Future(alarm) == first
		}); i >= 0 {
			alone[waiting[i].Pipeline] = true
			continue
		}
		i := slices.IndexFunc(under, func(one started) bool { return restate.Future(one.call) == first })
		step := under[i].step
		answer, failed := under[i].call.Response()
		under = slices.Delete(under, i, i+1)
		if failed != nil { // an operator cancelled this one
			answer = dataplatform.RunAnswer{Outcome: dataplatform.OutcomeFailed, Said: failed.Error()}
		}
		if answer.Outcome == dataplatform.OutcomeDone || came[step.Pipeline].Outcome != dataplatform.OutcomeDone {
			came[step.Pipeline] = Ended{Outcome: answer.Outcome, Said: short(answer.Said)}
		}
		// It stored what there was: what comes after it can go ahead, and it is run again for the rest
		if answer.Outcome == dataplatform.OutcomeDone && answer.Until != nil && !answer.Until.After(plan.ClosesAt) {
			step.NotBefore = answer.Until
			start(step)
		}
		join(answer.Then)
	}
}

// Errand is what a plan asks of a Pipeline.
type Errand struct {
	Step     dataplatform.PlanStep `json:"step"`
	ClosesAt time.Time             `json:"closes_at"`
	Again    bool                  `json:"again,omitempty"` // it was done in part, and this is for the rest
}

// Pipeline sees to one pipeline of one plan, keyed by the plan and its name.
type Pipeline struct {
	DataPlatform *DataPlatform
	Waits        Waits
}

// Definition is what the flows service serves.
func (p Pipeline) Definition() restate.ServiceDefinition {
	return restate.NewObject(PipelineObject,
		restate.WithDocumentation("One pipeline of a plan (night/2026-12-28/team_stats): run, waited for and run again until "+
			"it is done, has failed as often as it may, or the plan closes."),
		persistent,
	).
		Handler(runHandler, restate.NewObjectHandler(p.Run, restate.WithIngressPrivate(true)))
}

// Run has the pipeline run until there is nothing more to try, and answers with its last run. It is run at
// least once, however late it is, and never again after the plan's closing time: a night's totals read during
// the next games would be wrong under its date.
func (p Pipeline) Run(ctx restate.ObjectContext, ask Errand) (dataplatform.RunAnswer, error) {
	answer, err := p.see(ctx, ask)
	restate.ClearAll(ctx) // the plan keeps what it came to
	return answer, err
}

func (p Pipeline) see(ctx restate.ObjectContext, ask Errand) (dataplatform.RunAnswer, error) {
	parts := strings.SplitN(restate.Key(ctx), "/", 3)
	errand := Queued{Date: parts[1], RunPipeline: dataplatform.RunPipeline{Pipeline: ask.Step.Pipeline, Mark: ask.Step.Mark}}
	var next time.Time
	if ask.Step.NotBefore != nil {
		next = *ask.Step.NotBefore
	}
	last := dataplatform.RunAnswer{Outcome: dataplatform.OutcomeNotReady, Said: "the plan closed before the rest was due"}
	for failures, unanswered, again := 0, 0, ask.Again; ; again = true {
		if again {
			errand.ClosesAt = &ask.ClosesAt
		}
		// The time to wake at is recorded the first time through: a replay sleeps no longer
		if err := restate.Sleep(ctx, until(next)); err != nil {
			return dataplatform.RunAnswer{}, err
		}
		answer, err := restate.Object[dataplatform.RunAnswer](ctx, QueueObject, parts[0], runHandler).Request(errand)
		if err != nil {
			return answer, err
		}
		if answer.Outcome == tooLate {
			return last, nil
		}
		follow(ctx, PipelineObject, dataplatform.LookAnswer{Did: answer.Said, Reprice: answer.Reprice, Timed: answer.Timed, CameIn: answer.CameIn})
		now, stopped := clock(ctx)
		if stopped != nil {
			return answer, stopped
		}
		if answer.Outcome == dataplatform.OutcomeDone {
			if answer.Until != nil && !answer.Until.After(now) { // a time gone by would have it run without a pause
				later := p.Waits.after(now, answer, ask.Step)
				answer.Until = &later
			}
			return answer, nil
		}
		if answer.Outcome == lost {
			next = now.Add(p.Waits.Lost.after(unanswered))
			unanswered++
		} else {
			next, unanswered = p.Waits.after(now, answer, ask.Step), 0
		}
		if answer.Outcome == dataplatform.OutcomeFailed {
			failures++
		}
		if ask.Step.Tries != nil && failures >= *ask.Step.Tries || next.After(ask.ClosesAt) {
			return answer, nil
		}
		last = answer
		restate.Set(ctx, lastKey, Ended{Outcome: answer.Outcome, Said: short(answer.Said), Next: &next})
	}
}

// after is when a pipeline that isn't done is run again.
func (w Waits) after(now time.Time, answer dataplatform.RunAnswer, step dataplatform.PlanStep) time.Time {
	switch {
	case answer.Outcome == dataplatform.OutcomeBusy:
		return now.Add(cmp.Or(w.Busy, defaultBusy))
	case answer.Outcome == dataplatform.OutcomeNotReady && answer.Until != nil && answer.Until.After(now):
		return *answer.Until
	case answer.Outcome == dataplatform.OutcomeFailed && step.RetryMinutes != nil:
		return now.Add(time.Duration(*step.RetryMinutes) * time.Minute)
	}
	return now.Add(cmp.Or(w.Again, defaultAgain))
}

// Queued is a run of a pipeline that waits for its turn.
type Queued struct {
	Date     string     `json:"date"`
	ClosesAt *time.Time `json:"closes_at,omitempty"` // not run after this. None for a first run, which is made however late
	dataplatform.RunPipeline
}

// Queue has the pipelines of one kind of plan run one at a time, keyed by its name: a call that comes while
// another is going waits behind it, as every call of an object does.
type Queue struct{ DataPlatform *DataPlatform }

// Definition is what the flows service serves.
func (q Queue) Definition() restate.ServiceDefinition {
	return restate.NewObject(QueueObject,
		restate.WithDocumentation("Runs the pipelines of one kind of plan (night, morning, backfill), one at a time."),
		persistent,
	).
		Handler(runHandler, restate.NewObjectHandler(q.Run, lookOptions(planTimeout)...))
}

// Run makes the one call. Whether to make it again is the Pipeline's to say, so that the next in line isn't
// held up by one that nobody answers for.
func (q Queue) Run(ctx restate.ObjectContext, ask Queued) (dataplatform.RunAnswer, error) {
	answer, err := once(ctx, "run", func(rc context.Context) (dataplatform.RunAnswer, error) {
		if ask.ClosesAt != nil && time.Now().After(*ask.ClosesAt) { // it waited in line, or this service was down
			return dataplatform.RunAnswer{Outcome: tooLate, Said: "the plan closed before its turn came"}, nil
		}
		return q.DataPlatform.RunPlanned(rc, restate.Key(ctx), ask.Date, ask.RunPipeline)
	})
	if cancelled(err) {
		return answer, err
	}
	if err != nil {
		answer = dataplatform.RunAnswer{Outcome: lost, Said: err.Error()}
	}
	ctx.Log().Info("ran", "plan", restate.Key(ctx), "date", ask.Date, "pipeline", ask.Pipeline, "outcome", answer.Outcome, "said", answer.Said)
	return answer, nil
}

// clock is the time now, recorded: a replay goes by the same.
func clock(ctx restate.ObjectContext) (time.Time, error) {
	return restate.Run(ctx, func(restate.RunContext) (time.Time, error) { return time.Now(), nil }, restate.WithName("now"))
}

// until is how long it is until a time, by the wall clock, and nothing once it has gone by.
func until(at time.Time) time.Duration { return max(time.Until(at), 0) }

func short(said string) string { return said[:min(len(said), 200)] }

var closes = metrics.New(metrics.Spec{
	Name: "plan.closed", About: "A night's, a morning's or a backfill's pipelines, once none is tried again", Subject: "plan",
	Alerts: []metrics.InARow{
		{Count: 1, Subjects: []string{nightPlan}, Level: metrics.Critical, Title: "A night closed with post-game pipelines that never ran",
			Do: "Run the ones it names from the Data page, for that date, before the next games tip off. Nothing fills them in " +
				"later, and season totals taken during the games would be tonight's under the old date."},
		{Count: 1, Subjects: []string{backfillPlan}, Level: metrics.Warning,
			Title: "A past night was run again, and some of its pipelines never ran",
			Do:    "Open the ones it names on the Data page: their runs have the error. Then run the night again there."},
		{Count: 1, Level: metrics.Warning, Title: "A morning closed with pipelines that never ran",
			Do: "Open the ones it names on the Data page: their runs have the error. The next morning runs them again."},
	},
})

// reportClosed says of a plan that has closed whether every pipeline was done.
func reportClosed(name, date string, came map[string]Ended) {
	missing := map[string]any{}
	for pipeline, ended := range came {
		if ended.Outcome != dataplatform.OutcomeDone {
			missing[pipeline] = string(ended.Outcome)
		}
	}
	if len(missing) == 0 {
		closes.OK(metrics.On(name), metrics.Label("date", date))
		return
	}
	why := "never ran for " + date + ": " + strings.Join(slices.Sorted(maps.Keys(missing)), ", ")
	closes.Failed(why[:min(len(why), 300)], metrics.On(name), metrics.Label("date", date), metrics.Detail(missing))
}
