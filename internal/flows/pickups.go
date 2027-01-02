package flows

import (
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/court-vision/typestry/go/backend"
	restate "github.com/restatedev/sdk-go"
)

// Pickups is where a team's pickups come in, keyed by the team, so that what the
// team asks for is done in order: a pickup called off right after it was asked for
// is stored first and then cancelled. Its time goes the same way (Stored), behind a
// cancel that was in line by then, so one that is due the moment it is stored isn't made first.
//
// Restate's "accepted" is the backend's yes to the person. The backend waits a
// moment longer for the answer, and then not any more, so each command is brought to
// its end whatever happens (done): its one step is tried until the backend answers it.
// A pickup stored too late to be made is stored all the same: its first attempt finds
// it expired, and its owner is told. Its timer is its own object's (Pickup), as it is
// for one that a stream lane scheduled.
//
// The backend sends take under an idempotency key that names the player, so a second
// client that asks for him gets Restate's "previously accepted" at once.
type Pickups struct {
	Backend *Backend
}

const (
	// pickupQuiet is how long a command may go without an answer of the backend's before each further
	// try counts as a run of the job: past a deploy of the backend, which heals by itself.
	pickupQuiet = time.Minute

	// keyRetention is how long Restate knows a command's idempotency key once the command is done. A
	// stored pickup changes the next key for its player, so this only has to outlast a client
	// that looked just before. And a command that ended in an error (the two services' tokens
	// differed) mustn't keep the player from being scheduled for a day, which is Restate's own rule.
	keyRetention = 5 * time.Minute
)

// PickupsHandlers is every handler the object serves.
var PickupsHandlers = append(slices.Clone(backend.PickupsCommands), storedHandler)

const storedHandler = "stored" // told by take that a pickup was stored, and when it is due

// pickupDue is what Stored takes: a pickup that was stored, and when its first attempt is due.
type pickupDue struct {
	PickupID backend.PickupID `json:"pickup_id"`
	Due
}

// Definition is what the flows service serves.
func (p Pickups) Definition() restate.ServiceDefinition {
	return restate.NewObject(backend.PickupsObject,
		restate.WithDocumentation("A team's scheduled pickups as they come in, keyed by its id in usr.teams: stores each, "+
			"gives its Pickup object the time, and calls it off."),
		persistent, restate.WithIdempotencyRetention(keyRetention),
	).
		Handler(backend.PickupsTakeCommand, restate.NewObjectHandler(p.Take)).
		Handler(backend.PickupsCancelCommand, restate.NewObjectHandler(p.Cancel)).
		Handler(storedHandler, restate.NewObjectHandler(p.Stored, restate.WithIngressPrivate(true)))
}

// Take stores the pickup and has it timed. It answers as the backend's step does: stored,
// or why not (that player is scheduled already, or a stream lane took the player to drop),
// and then the row is kept as failed.
func (p Pickups) Take(ctx restate.ObjectContext, cmd backend.TakePickup) (backend.PickupAnswer, error) {
	if err := checkCommand(ctx, p.Backend.Token, backend.PickupsObject, backend.PickupsTakeCommand); err != nil {
		return backend.PickupAnswer{}, err
	}
	id := strconv.Itoa(int(cmd.PickupID))
	answer, err := p.done(ctx, id, "write", func(rc restate.RunContext) (backend.PickupAnswer, error) {
		return p.Backend.WritePickup(rc, id, cmd.Pickup)
	})
	if err != nil {
		return backend.PickupAnswer{}, err
	}
	if answer.Outcome == backend.PickupOutcomeStored && answer.DueAt != nil {
		restate.ObjectSend(ctx, backend.PickupsObject, restate.Key(ctx), storedHandler).Send(pickupDue{PickupID: cmd.PickupID, Due: Due{DueAt: *answer.DueAt}})
	}
	return answer, nil
}

// Stored gives a stored pickup's object its time. Whoever called it off before it was stored was told that it will
// be off, so its cancel, in line since then, has come first: the pickup then finds its row cancelled and ends.
func (p Pickups) Stored(ctx restate.ObjectContext, stored pickupDue) (restate.Void, error) {
	sendTime(ctx, backend.PickupObject, strconv.Itoa(int(stored.PickupID)), stored.DueAt)
	return restate.Void{}, nil
}

// Cancel calls a pickup off, and has its timer dropped once the row says so. One whose waiver claim the
// provider wouldn't give back (claim_kept) stays as it is, timer and all.
func (p Pickups) Cancel(ctx restate.ObjectContext, cmd backend.CallOffPickup) (backend.PickupAnswer, error) {
	if err := checkCommand(ctx, p.Backend.Token, backend.PickupsObject, backend.PickupsCancelCommand); err != nil {
		return backend.PickupAnswer{}, err
	}
	team, err := strconv.Atoi(restate.Key(ctx))
	if err != nil {
		return backend.PickupAnswer{}, restate.ToTerminalError(err, restate.WithErrorCode(400))
	}
	id := strconv.Itoa(int(cmd.PickupID))
	answer, err := p.done(ctx, id, "cancel", func(rc restate.RunContext) (backend.PickupAnswer, error) {
		return p.Backend.CancelPickup(rc, id, backend.CancelPickup{TeamID: backend.TeamID(team)})
	})
	if err != nil {
		return backend.PickupAnswer{}, err
	}
	if answer.Outcome == backend.PickupOutcomeCancelled {
		restate.ObjectSend(ctx, backend.PickupObject, id, dropHandler).Send(restate.Void{})
	}
	return answer, nil
}

// done is the answer of a command's one step, which is tried until the backend gives one, also when it
// refuses the call (its token changed in the middle of a deploy): its owner has been told that it
// will happen. James hears of one that doesn't get there.
func (p Pickups) done(ctx restate.ObjectContext, id, name string, step func(restate.RunContext) (backend.PickupAnswer, error),
) (backend.PickupAnswer, error) {
	start, err := restate.Run(ctx, func(restate.RunContext) (time.Time, error) { return time.Now(), nil }, restate.WithName("at"))
	if err != nil {
		return backend.PickupAnswer{}, err
	}
	answer, err := restate.Run(ctx, func(rc restate.RunContext) (backend.PickupAnswer, error) {
		at := time.Now()
		answer, err := step(rc)
		p.Backend.PickupTried(start, at, err)
		if err == nil {
			return answer, nil
		}
		return answer, errors.New(err.Error()) // no terminal error, which a refusal is: that would end it
	}, restate.WithInitialRetryInterval(200*time.Millisecond), restate.WithRetryIntervalFactor(2),
		restate.WithMaxRetryInterval(time.Minute), restate.WithName(name))
	if err != nil { // only an operator ends it
		ctx.Log().Error("a pickup's command was stopped before it was done", "team", restate.Key(ctx), "pickup", id, "step", name,
			"error", err.Error())
	}
	return answer, err
}
