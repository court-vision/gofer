package flows

import (
	"context"
	"slices"
	"time"

	"github.com/court-vision/typestry/go/backend"
	restate "github.com/restatedev/sdk-go"
)

// Ask is what a team's user asked Dime to do at a time ("at 6:30 tonight, check
// whether Wemby plays"), keyed by the team: one check-in runs on a team at a
// time, so its asks go one after another.
//
// take and call_off are commands, each brought to its end whatever happens (toTheEnd): the
// step stores the ask or calls it off, and answers when the team's asks are looked at next. An
// ask called off right after it was sent is stored first and then called off, also when it was due
// at once: its timer comes behind that command. fire has the backend start
// the ones that are due, each as a check-in that goes on by itself; the answer
// comes at once. An ask whose team has a check-in running waits for it: the
// backend sends look when that check-in ends, and the timer is set for when it
// would be given up on, in case that word never comes.
//
// schedule and cancel are take and call_off as they were while the backend waited until the ask was
// stored. They go once nothing sends them.
type Ask struct {
	Backend *Backend
	Retry   Retry // after a look the backend didn't answer
}

// AskHandlers is every handler the object serves.
var AskHandlers = append(slices.Clone(backend.AskCommands), fireHandler, timeHandler)

func (a Ask) timer() timer { return timer{object: backend.AskObject, retry: a.Retry} }

// Definition is what the flows service serves.
func (a Ask) Definition() restate.ServiceDefinition {
	slow := restate.WithInactivityTimeout(runTimeout + time.Minute)
	return restate.NewObject(backend.AskObject,
		restate.WithDocumentation("What a team's user asked Dime to do at a time, keyed by the team's id in usr.teams: "+
			"stores and cancels the asks, and starts each at its time."),
		persistent,
	).
		Handler(backend.AskTakeCommand, restate.NewObjectHandler(a.Take)).
		Handler(backend.AskCallOffCommand, restate.NewObjectHandler(a.CallOff)).
		Handler(backend.AskScheduleCommand, restate.NewObjectHandler(a.Schedule)).
		Handler(backend.AskCancelCommand, restate.NewObjectHandler(a.Cancel)).
		Handler(backend.AskLookCommand, restate.NewObjectHandler(a.Look, slow)).
		Handler(fireHandler, restate.NewObjectHandler(a.Fire, restate.WithIngressPrivate(true), slow)).
		Handler(timeHandler, restate.NewObjectHandler(a.timer().Time, restate.WithIngressPrivate(true)))
}

// Take stores the ask and times it.
func (a Ask) Take(ctx restate.ObjectContext, cmd backend.TakeAsk) (backend.AskAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AskObject, backend.AskTakeCommand); err != nil {
		return backend.AskAnswer{}, err
	}
	team := restate.Key(ctx)
	return toTheEndAndTimed(ctx, a.timer(), a.Backend, asksJob, "write", func(rc context.Context) (backend.AskAnswer, error) {
		return a.Backend.WriteAsk(rc, team, cmd)
	}, askDue)
}

// CallOff calls the ask off and times what is left.
func (a Ask) CallOff(ctx restate.ObjectContext, cmd backend.CancelAsk) (backend.AskAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AskObject, backend.AskCallOffCommand); err != nil {
		return backend.AskAnswer{}, err
	}
	team := restate.Key(ctx)
	return toTheEndAndTimed(ctx, a.timer(), a.Backend, asksJob, "cancel", func(rc context.Context) (backend.AskAnswer, error) {
		return a.Backend.CancelAsk(rc, team, cmd)
	}, askDue)
}

// Schedule stores the ask and times it.
func (a Ask) Schedule(ctx restate.ObjectContext, cmd backend.ScheduleAsk) (backend.AskAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AskObject, backend.AskScheduleCommand); err != nil {
		return backend.AskAnswer{}, err
	}
	team := restate.Key(ctx)
	return command(ctx, a.timer(), "store", func(rc context.Context) (backend.AskAnswer, error) {
		return a.Backend.StoreAsk(rc, team, cmd)
	}, askDue)
}

// Cancel calls the ask off and times what is left.
func (a Ask) Cancel(ctx restate.ObjectContext, cmd backend.CancelAsk) (backend.AskAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AskObject, backend.AskCancelCommand); err != nil {
		return backend.AskAnswer{}, err
	}
	team := restate.Key(ctx)
	return command(ctx, a.timer(), "cancel", func(rc context.Context) (backend.AskAnswer, error) {
		return a.Backend.CancelAsk(rc, team, cmd)
	}, askDue)
}

// Look starts the asks that are due now rather than at the timer's time: what
// they waited for has ended.
func (a Ask) Look(ctx restate.ObjectContext, why backend.Look) (backend.AskAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AskObject, backend.AskLookCommand); err != nil {
		return backend.AskAnswer{}, err
	}
	ctx.Log().Info("asked to look at a team's asks", "key", restate.Key(ctx), "why", why.Why)
	answer, err := a.run(ctx)
	if later := a.timer().next(ctx, answer.DueAt, err); later != nil {
		return answer, later
	}
	return answer, err
}

// Fire starts the team's asks that are due, and times the next.
func (a Ask) Fire(ctx restate.ObjectContext, _ restate.Void) (restate.Void, error) {
	if mine, err := a.timer().took(ctx); err != nil || !mine {
		return restate.Void{}, err
	}
	answer, err := a.run(ctx)
	return restate.Void{}, a.timer().next(ctx, answer.DueAt, err)
}

func (a Ask) run(ctx restate.ObjectContext) (backend.AskAnswer, error) {
	team := restate.Key(ctx)
	return once(ctx, "run", func(rc context.Context) (backend.AskAnswer, error) { return a.Backend.RunAsks(rc, team) })
}

func askDue(a backend.AskAnswer) *time.Time { return a.DueAt }
