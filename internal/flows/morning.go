package flows

import (
	"cmp"
	"slices"

	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// Rankings is one day's rankings, keyed by the date: the live projection and the
// boards built on it, the scores of the nights since, and the analyst's run, each a
// look of its own.
//
// Nothing outside the flows starts it. The fantasy day turning gives the new day its
// time (the calendar's day-turn), and the look that stores a night's game logs brings
// it forward, since that is what the morning waits for. A morning still without its
// logs answers when it goes ahead with what there is.
//
// What a look has to know of the ones before it, how each pipeline they ran went, is
// the morning's memory, which the data platform writes and the object keeps, as it
// does a night's.
type Rankings struct {
	DataPlatform *DataPlatform
	Retry        Retry // after a look the data platform didn't answer
}

// RankingsObject has no command: only the other flows send it its time.
const RankingsObject = string(dataplatform.TimedObjectRankings)

// RankingsHandlers is every handler the object serves.
var RankingsHandlers = slices.Clone(lookHandlers)

func (r Rankings) timer() timer { return timer{object: RankingsObject, retry: r.Retry} }

// Definition is what the flows service serves.
func (r Rankings) Definition() restate.ServiceDefinition {
	return restate.NewObject(RankingsObject,
		restate.WithDocumentation("A day's rankings, keyed by the date: the projection and the boards, the scores of the "+
			"nights since, then the analyst, one a look."),
		persistent,
	).
		Handler(fireHandler, restate.NewObjectHandler(r.Fire, lookOptions(morningTimeout)...)).
		Handler(timeHandler, restate.NewObjectHandler(r.timer().Time, restate.WithIngressPrivate(true)))
}

// Fire is one look at the morning.
func (r Rankings) Fire(ctx restate.ObjectContext, _ restate.Void) (restate.Void, error) {
	if mine, err := r.timer().took(ctx); err != nil || !mine {
		return restate.Void{}, err
	}
	memory, err := restate.Get[*dataplatform.MorningMemory](ctx, memoryKey)
	if err != nil {
		return restate.Void{}, err
	}
	memory = cmp.Or(memory, &dataplatform.MorningMemory{}) // sent from the first look on: it says that this object keeps one
	answer, unanswered := looker{timer: r.timer(), call: r.DataPlatform.LookAtMorning}.look(ctx, dataplatform.Look{Morning: memory})
	if err := r.timer().next(ctx, answer.DueAt, unanswered); err != nil {
		return restate.Void{}, err
	}
	if unanswered != nil {
		return restate.Void{}, nil // timed again for later, with the memory as it was
	}
	// Kept also once nothing is left, which cleared the object: whoever gives the day a time again
	// (the night's game logs, the timers read at startup) finds a morning that knows what it has done
	restate.Set(ctx, memoryKey, *cmp.Or(answer.Morning, memory))
	return restate.Void{}, nil
}

// Morning is the object that had a day's rankings before Rankings, and keeps nothing of
// them. Nobody gives it a time any more. One that still holds a timer is told by its look
// to hand the day over. It can go once a day has passed since the data platform began to
// name Rankings.
type Morning struct {
	DataPlatform *DataPlatform
	Retry        Retry // after a look the data platform didn't answer
}

// MorningObject has no command either.
const MorningObject = string(dataplatform.TimedObjectMorning)

// MorningHandlers is every handler the object serves.
var MorningHandlers = slices.Clone(lookHandlers)

// Definition is what the flows service serves.
func (m Morning) Definition() restate.ServiceDefinition {
	look := looker{timer: timer{object: MorningObject, retry: m.Retry}, call: m.DataPlatform.LookAtMorning}
	return restate.NewObject(MorningObject,
		restate.WithDocumentation("What had a day's rankings before Rankings: a day it still holds is handed over."),
		persistent,
	).
		Handler(fireHandler, restate.NewObjectHandler(look.fire, lookOptions(morningTimeout)...)).
		Handler(timeHandler, restate.NewObjectHandler(look.timer.Time, restate.WithIngressPrivate(true)))
}
