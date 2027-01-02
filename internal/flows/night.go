package flows

import (
	"time"

	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// Night is where one game night stands, keyed by its date, as the clock has it from live
// stats. It runs nothing: what a night has to run is its plan's (plan.go).
//
// state is the clock's command, sent from each live-stats answer that reads
// differently from the last one it got in. A final box score's lines newly in the
// game log have the pricing engine price again, and every game final gives the night's plan
// its time. A state sent again changes nothing, however late: the night keeps what it has
// been told, a few words a night.
type Night struct {
	DataPlatform *DataPlatform
}

// State keys of a night.
const (
	linesKey = "lines_at" // the newest box score lines the engine has been poked for
	finalKey = "final"    // every game is, and the plan has been told
)

// NightHandlers is every handler the object serves.
var NightHandlers = dataplatform.NightCommands

// Definition is what the flows service serves.
func (n Night) Definition() restate.ServiceDefinition {
	return restate.NewObject(dataplatform.NightObject,
		restate.WithDocumentation("Where a game night stands, keyed by its date: each final box score has the engine price "+
			"again, and the last one starts the night's plan."),
		persistent,
	).
		Handler(dataplatform.NightStateCommand, restate.NewObjectHandler(n.State))
}

// State takes where the night stands. It has to be signed, unlike a poke of the
// engine: a night called final too soon would have its game logs read, and its
// matchups settled, while games are still on.
func (n Night) State(ctx restate.ObjectContext, said dataplatform.NightState) (dataplatform.Taken, error) {
	if err := checkCommand(ctx, n.DataPlatform.Token, dataplatform.NightObject, dataplatform.NightStateCommand); err != nil {
		return dataplatform.Taken{}, err
	}
	known, err := restate.Get[bool](ctx, finalKey)
	if err != nil {
		return dataplatform.Taken{}, err
	}
	lines, err := restate.Get[*time.Time](ctx, linesKey)
	if err != nil {
		return dataplatform.Taken{}, err
	}
	stored := said.LinesAt != nil && (lines == nil || said.LinesAt.After(*lines))
	final := said.Final && !known
	if !stored && !final {
		return dataplatform.Taken{}, nil
	}
	now, stopped := clock(ctx)
	if stopped != nil {
		return dataplatform.Taken{}, stopped
	}
	if stored {
		restate.Set(ctx, linesKey, *said.LinesAt)
		poke(ctx, "a final box score of "+restate.Key(ctx))
	}
	if final {
		restate.Set(ctx, finalKey, true)
		ctx.Log().Info("every game is final", "night", restate.Key(ctx))
		sendTime(ctx, PlanObject, nightPlan+"/"+restate.Key(ctx), now)
	}
	return dataplatform.Taken{DueAt: &now}, nil
}
