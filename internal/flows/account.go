package flows

import (
	"context"
	"slices"
	"time"

	"github.com/court-vision/typestry/go/backend"
	restate "github.com/restatedev/sdk-go"
)

// Account is a user, keyed by their id: the settings they save, one save at a time and in the
// order they came, since the account's own reach every team of theirs.
//
// take is a command, brought to its end whatever happens (toTheEnd): its step stores the settings,
// and then each object whose time they decide is told to look again (the user's teams). The object
// keeps nothing. The backend stores a save itself when the answer takes more than a moment, since a desk
// works out the next one from what is stored: the step then finds it done, and names the same teams.
//
// save is take as it was while the backend waited until the settings were stored. It goes once
// nothing sends it.
type Account struct {
	Backend *Backend
}

// AccountHandlers is every handler the object serves.
var AccountHandlers = slices.Clone(backend.AccountCommands)

// Definition is what the flows service serves.
func (a Account) Definition() restate.ServiceDefinition {
	return restate.NewObject(backend.AccountObject,
		restate.WithDocumentation("A user's settings, keyed by the user's id: stores what they save, and has what follows from "+
			"it look again."),
		persistent,
	).
		Handler(backend.AccountTakeCommand, restate.NewObjectHandler(a.Take)).
		Handler(backend.AccountSaveCommand, restate.NewObjectHandler(a.Save))
}

// Take stores the settings and sends on the times that follow. It answers saved, or refused with why.
func (a Account) Take(ctx restate.ObjectContext, cmd backend.TakeSettings) (backend.SettingsAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AccountObject, backend.AccountTakeCommand); err != nil {
		return backend.SettingsAnswer{}, err
	}
	user := restate.Key(ctx)
	answer, err := toTheEnd(ctx, a.Backend, settingsJob, "write", func(rc context.Context) (backend.SettingsAnswer, error) {
		return a.Backend.WriteSettings(rc, user, cmd)
	})
	if err != nil {
		return answer, err
	}
	a.saved(ctx, cmd.Kind, answer)
	return answer, nil
}

// Save stores the settings and sends on the times that follow. It answers saved,
// refused with why, or late.
func (a Account) Save(ctx restate.ObjectContext, cmd backend.SaveSettings) (backend.SettingsAnswer, error) {
	if err := checkCommand(ctx, a.Backend.Token, backend.AccountObject, backend.AccountSaveCommand); err != nil {
		return backend.SettingsAnswer{}, err
	}
	user, late := restate.Key(ctx), backend.SettingsAnswer{Outcome: backend.SettingsOutcomeLate, Timed: []backend.Timer{}}
	answer, err := restate.Run(ctx, func(rc restate.RunContext) (backend.SettingsAnswer, error) {
		if !time.Now().Before(cmd.GoodUntil) {
			return late, nil
		}
		return a.Backend.SaveSettings(rc, user, cmd)
	}, restate.WithInitialRetryInterval(200*time.Millisecond), restate.WithRetryIntervalFactor(2),
		restate.WithMaxRetryInterval(time.Second), restate.WithName("save"))
	if err != nil {
		if cancelled(err) {
			return backend.SettingsAnswer{}, err
		}
		// The step refused the call itself (a token or a body it can't take): the backend writes them, as for a late one.
		ctx.Log().Error("settings weren't saved", "key", user, "kind", cmd.Kind, "error", err.Error())
		return late, nil
	}
	a.saved(ctx, cmd.Kind, answer)
	return answer, nil
}

// saved has the objects whose times rest on what was saved look again.
func (a Account) saved(ctx restate.ObjectContext, kind backend.SettingsKind, answer backend.SettingsAnswer) {
	ctx.Log().Info("settings", "key", restate.Key(ctx), "kind", kind, "outcome", answer.Outcome, "timed", len(answer.Timed))
	for _, due := range answer.Timed {
		giveTime(ctx, string(due.Object), due.Key, due.DueAt)
	}
}
