package flows

import (
	"strconv"
	"time"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// Facts takes what the data platform's looks found that somebody's team may be about
// (a verdict, a news item, a change to the schedule) to the backend, which says whose.
// The data platform knows no team of anybody's, and these flows work nothing out.
//
// take is one step and what follows from its answer: each team that has a player it is
// about hears it (Team), and each whose times rest on the schedule looks again. It keeps
// nothing and has no key: a team that is told a thing twice, or late, knows it.
type Facts struct {
	Backend *Backend
}

const (
	FactsService = "Facts"
	takeHandler  = "take" // told by a look what came in (follow)
)

// factsPatience is how long the backend is asked before what came in is given up on: past a
// deploy or a crash, and while a verdict still matters before a tip.
const factsPatience = 2 * time.Hour

// FactsHandlers is every handler the service serves.
var FactsHandlers = []string{takeHandler}

// Definition is what the flows service serves.
func (f Facts) Definition() restate.ServiceDefinition {
	return restate.NewService(FactsService,
		restate.WithDocumentation("What came in from outside, and whose team it is about: the backend says, and each team hears it."),
		persistent, restate.WithJournalRetention(beatRetention),
	).
		Handler(takeHandler, restate.NewServiceHandler(f.Take, restate.WithIngressPrivate(true),
			restate.WithInactivityTimeout(quickTimeout+time.Minute)))
}

// Take asks whose teams it is about, and tells them.
func (f Facts) Take(ctx restate.Context, came backend.CameIn) (restate.Void, error) {
	// Kept, so that a run given up on after a deploy in between is still reported from when it was first asked
	start, err := restate.Run(ctx, func(restate.RunContext) (time.Time, error) { return time.Now(), nil }, restate.WithName("at"))
	if err != nil {
		return restate.Void{}, err
	}
	request := asOneRequest(ctx.Request().ID)
	answer, err := restate.Run(ctx, func(rc restate.RunContext) (backend.FactsAnswer, error) {
		return f.Backend.TakeFacts(rc, request, came)
	}, restate.WithInitialRetryInterval(time.Second), restate.WithRetryIntervalFactor(2),
		restate.WithMaxRetryInterval(time.Minute), restate.WithMaxRetryDuration(factsPatience), restate.WithName("take"))
	if err != nil {
		if !cancelled(err) {
			ctx.Log().Error("nobody was told what came in", "verdicts", len(came.Verdicts), "news", len(came.News),
				"schedule_moved", came.ScheduleMoved, "error", err.Error())
			f.Backend.FactsGivenUp(request, start, err)
		}
		return restate.Void{}, err
	}
	ctx.Log().Info("what came in", "did", answer.Did, "teams", len(answer.Heard), "timed", len(answer.Timed))
	for _, team := range answer.Heard {
		restate.ObjectSend(ctx, backend.TeamObject, strconv.Itoa(int(team.TeamID)), hearHandler).Send(team.Heard)
	}
	for _, due := range answer.Timed {
		giveTime(ctx, string(due.Object), due.Key, due.DueAt)
	}
	return restate.Void{}, nil
}

// cameIn is what a look of the data platform's found, as the backend's step takes it. Its
// lists are never nil, which the step would refuse.
func cameIn(c dataplatform.CameIn) backend.CameIn {
	verdicts, news := make([]backend.VerdictKey, 0, len(c.Verdicts)), make([]backend.NewsItemID, 0, len(c.News))
	for _, v := range c.Verdicts {
		verdicts = append(verdicts, backend.VerdictKey{PlayerID: backend.NBAPlayerID(v.PlayerID), GameDate: v.GameDate})
	}
	for _, id := range c.News {
		news = append(news, backend.NewsItemID(id))
	}
	return backend.CameIn{Verdicts: verdicts, News: news, ScheduleMoved: c.ScheduleMoved}
}
