package flows

import (
	"context"
	"slices"
	"time"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// League is a fantasy league that somebody here has a team in, keyed by its id. ESPN
// can't tell us when a league changes, so the object holds when it is next asked.
//
// open is the backend's word that somebody has the league open, good until the time it
// gives and said again while they do. The first one has the league looked at now; one
// that comes while the last still holds only makes it hold longer, unless an operator
// has cancelled a look since: then nothing is timed, and the word times it again.
//
// refresh is a page that is about to draw the league from our copy, and waits: it is the
// word that the league is open and a look at it, now. The data platform then asks only
// about what the page needs, and has the next look, due at once, see to the rest.
//
// The look has the data platform ask ESPN whether anything has changed, store what has,
// and answer with when to ask again: in seconds while the league is open, and otherwise
// in minutes. How often is the data platform's to say. A league nobody has opened yet is
// timed by the list the calendar reads each day (Timers).
//
// Each answer also says which version our copy is at, and that goes to the live wire,
// which tells the pages that show the league (Tell). It is no step of the look's: what
// doesn't get through is told with the next look, and nothing here waits for it.
type League struct {
	DataPlatform *DataPlatform
	Tell         func(dataplatform.LeagueAt) // must not wait; nil: nobody is told
	Retry        Retry                       // after a look the data platform didn't answer
}

const openKey = "open_until" // until when somebody has the league open, as the last word of it said

// LeagueHandlers is every handler the object serves.
var LeagueHandlers = append(slices.Clone(backend.LeagueCommands), lookHandlers...)

func (l League) timer() timer { return timer{object: backend.LeagueObject, retry: l.Retry} }

func (l League) looker() looker {
	return looker{timer: l.timer(), call: l.lookAndTell, marks: true, opens: true}
}

func (l League) lookAndTell(ctx context.Context, league string, look dataplatform.Look) (dataplatform.LookAnswer, error) {
	answer, err := l.DataPlatform.LookAtLeague(ctx, league, look)
	if err == nil && answer.League != nil && l.Tell != nil {
		l.Tell(*answer.League)
	}
	return answer, err
}

// Definition is what the flows service serves.
func (l League) Definition() restate.ServiceDefinition {
	look := l.looker()
	return restate.NewObject(backend.LeagueObject,
		restate.WithDocumentation("A fantasy league, keyed by its id: asks ESPN whether it has changed, every few seconds "+
			"while somebody has it open, and keeps our copy of it."),
		persistent, restate.WithJournalRetention(beatRetention),
	).
		Handler(backend.LeagueOpenCommand, restate.NewObjectHandler(l.Open)).
		Handler(backend.LeagueRefreshCommand, restate.NewObjectHandler(l.Refresh, restate.WithInactivityTimeout(leagueTimeout+time.Minute))).
		Handler(fireHandler, restate.NewObjectHandler(look.fire, lookOptions(leagueTimeout)...)).
		Handler(timeHandler, restate.NewObjectHandler(look.timer.Time, restate.WithIngressPrivate(true)))
}

// Open takes the word that somebody has the league open. It has to be signed, as a
// source's beat has: it sets off calls of somebody else's service.
func (l League) Open(ctx restate.ObjectContext, said backend.OpenLeague) (backend.Told, error) {
	if err := checkCommand(ctx, l.DataPlatform.Token, backend.LeagueObject, backend.LeagueOpenCommand); err != nil {
		return backend.Told{}, err
	}
	held, err := restate.Get[*time.Time](ctx, openKey)
	if err != nil {
		return backend.Told{}, err
	}
	stopped, err := restate.Get[bool](ctx, stoppedKey)
	if err != nil {
		return backend.Told{}, err
	}
	now, err := restate.Run(ctx, func(restate.RunContext) (time.Time, error) { return time.Now(), nil }, restate.WithName("at"))
	if err != nil {
		return backend.Told{}, err
	}
	if held == nil || said.Until.After(*held) {
		restate.Set(ctx, openKey, said.Until)
	}
	if held == nil || !held.After(now) || stopped {
		due, err := l.timer().hold(ctx, now)
		return backend.Told{DueAt: &due}, err
	}
	return backend.Told{}, nil // looked at every few seconds already
}

// Refresh looks at the league now, for a page that waits. It answers once the look is
// done, whether ESPN answered or not: our copy says when it was last checked, and the
// page goes by that. Calls for one league queue, and the look tells the data platform
// since when each has waited, so one look answers all who came before it began.
func (l League) Refresh(ctx restate.ObjectContext, asked backend.RefreshLeague) (backend.Told, error) {
	if err := checkCommand(ctx, l.DataPlatform.Token, backend.LeagueObject, backend.LeagueRefreshCommand); err != nil {
		return backend.Told{}, err
	}
	held, err := restate.Get[*time.Time](ctx, openKey)
	if err != nil {
		return backend.Told{}, err
	}
	if held == nil || asked.Until.After(*held) {
		restate.Set(ctx, openKey, asked.Until)
	}
	if err := l.timer().takeOver(ctx); err != nil {
		return backend.Told{}, err
	}
	answer, failed := l.looker().now(ctx, &asked.AskedAt)
	if failed != nil || answer == nil {
		return backend.Told{}, failed
	}
	return backend.Told{DueAt: answer.DueAt}, nil
}
