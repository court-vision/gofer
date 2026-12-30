package flows

import (
	"slices"
	"time"

	"github.com/court-vision/typestry/go/backend"
	"github.com/google/uuid"
	restate "github.com/restatedev/sdk-go"
)

// Checkin is one of Dime's check-ins on a team, or an ask of its user's that has
// come due, keyed by the check-in's id.
//
// run is a command with one step: the whole turn, which the backend answers once
// it has ended. A step that breaks off (a deploy, a crash) is asked again at
// once, and the backend runs the check-in a second time, telling Dime what it had
// done, or waits for the first when that one still goes on. How often it may
// begin, and when it is too late to, is the backend's to say: it answers with how
// the check-in ended. The object keeps nothing.
type Checkin struct {
	Backend *Backend
}

// CheckinHandlers is every handler the object serves.
var CheckinHandlers = slices.Clone(backend.CheckinCommands)

// Definition is what the flows service serves.
func (c Checkin) Definition() restate.ServiceDefinition {
	return restate.NewObject(backend.CheckinObject,
		restate.WithDocumentation("One of Dime's check-ins, keyed by its id in usr.ai_checkins: runs it to its end, and "+
			"again if it is cut off."),
		persistent,
	).
		Handler(backend.CheckinRunCommand, restate.NewObjectHandler(c.Run, restate.WithInactivityTimeout(checkinTimeout+time.Minute)))
}

// Run runs the check-in to its end. Past checkinPatience the backend has failed it
// by itself (its row says when it counts as dead), so there is nothing left to run.
func (c Checkin) Run(ctx restate.ObjectContext, cmd backend.RunCheckin) (backend.CheckinAnswer, error) {
	if err := checkCommand(ctx, c.Backend.Token, backend.CheckinObject, backend.CheckinRunCommand); err != nil {
		return backend.CheckinAnswer{}, err
	}
	id, start := restate.Key(ctx), time.Now()
	request := uuid.NewSHA1(uuid.Nil, []byte(ctx.Request().ID)).String() // a replay has to come to the same one
	answer, err := restate.Run(ctx, func(rc restate.RunContext) (backend.CheckinAnswer, error) {
		return c.Backend.RunCheckin(rc, id, request, cmd)
	}, restate.WithInitialRetryInterval(time.Second), restate.WithRetryIntervalFactor(2),
		restate.WithMaxRetryInterval(15*time.Second), restate.WithMaxRetryDuration(checkinPatience), restate.WithName("run"))
	if err != nil {
		if !cancelled(err) {
			ctx.Log().Error("a check-in wasn't run to its end", "key", id, "error", err.Error())
			c.Backend.CheckinGivenUp(request, start, err)
		}
		return answer, err
	}
	ctx.Log().Info("check-in", "key", id, "outcome", answer.Outcome)
	return answer, nil
}
