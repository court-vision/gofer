package flows

import (
	"context"
	"crypto/hmac"
	"errors"
	"strings"
	"time"

	"gofer/internal/ingress"

	restate "github.com/restatedev/sdk-go"
)

// errUnsigned answers a command none of our services signed (internal/ingress): a
// terminal 401, before any step runs.
var errUnsigned = restate.ToTerminalError(errors.New("a command our services didn't sign"), restate.WithErrorCode(401))

// checkCommand refuses the running command unless the backend signed it, or for
// a night's state the clock. With no token, nothing is accepted.
func checkCommand(ctx restate.ObjectContext, token, object, handler string) error {
	req := ctx.Request()
	got := req.Headers.Get(ingress.CommandHeader)
	if got == "" {
		for name, value := range req.Headers.Iter() { // header names as the ingress kept them
			if strings.EqualFold(name, ingress.CommandHeader) {
				got = value
				break
			}
		}
	}
	want := ingress.SignCommand(token, object, restate.Key(ctx), handler, req.Body)
	if token == "" || got == "" || !hmac.Equal([]byte(got), []byte(want)) {
		ctx.Log().Error("command refused: not signed by our services", "object", object, "key", restate.Key(ctx), "handler", handler)
		return errUnsigned
	}
	return nil
}

// Restate's "accepted" is the backend's yes to the person: a pickup, a lane, an ask, a
// change to one, or settings will be stored. The backend waits a moment longer for the answer, to show a
// refusal while they are still looking, and then not any more. So a command is brought to its
// end whatever happens (toTheEnd), in the order that its team (or for settings, its user) sent them.

const (
	// commandQuiet is how long a command may go without an answer of the backend's before each further
	// try counts as a run of the job: past a deploy of the backend, which heals by itself.
	commandQuiet = time.Minute

	// keyRetention is how long Restate knows the idempotency key of a command that says what is asked
	// for (a player to add, a spot to stream) once the command is done. What was stored changes the
	// next key, so this only has to outlast a client that looked just before. And a command that
	// ended in an error (the two services' tokens differed) mustn't keep the same thing from being
	// asked for during a day, which is Restate's own rule.
	keyRetention = 5 * time.Minute
)

// toTheEnd is the answer of a command's one step, which is tried until the backend gives one, also when it
// refuses the call (its token changed in the middle of a deploy): its owner has been told that it
// will happen. James hears of one that doesn't get there, as runs of the job that failed.
func toTheEnd[A any](ctx restate.ObjectContext, b *Backend, job, step string, call func(context.Context) (A, error)) (A, error) {
	var none A
	start, err := restate.Run(ctx, func(restate.RunContext) (time.Time, error) { return time.Now(), nil }, restate.WithName("at"))
	if err != nil {
		return none, err
	}
	answer, err := restate.Run(ctx, func(rc restate.RunContext) (A, error) {
		at := time.Now()
		answer, err := call(rc)
		b.tried(job, start, at, err)
		if err == nil {
			return answer, nil
		}
		return none, errors.New(err.Error()) // no terminal error, which a refusal is: that would end it
	}, restate.WithInitialRetryInterval(200*time.Millisecond), restate.WithRetryIntervalFactor(2),
		restate.WithMaxRetryInterval(time.Minute), restate.WithName(step))
	if err != nil { // only an operator ends it
		ctx.Log().Error("a command was stopped before it was done", "job", job, "key", restate.Key(ctx), "step", step, "error", err.Error())
	}
	return answer, err
}

// toTheEndAndTimed is toTheEnd for a command on rows that its own object times (a team's lanes, its asks):
// next is what the answer leaves to time. Until the step is answered, the object keeps the timer it had.
func toTheEndAndTimed[A any](ctx restate.ObjectContext, t timer, b *Backend, job, step string, call func(context.Context) (A, error),
	next func(A) *time.Time) (A, error) {
	answer, err := toTheEnd(ctx, b, job, step, call)
	if err != nil {
		return answer, err
	}
	restate.Clear(ctx, missedKey)
	restate.Clear(ctx, stoppedKey)
	return answer, t.arm(ctx, next(answer))
}
