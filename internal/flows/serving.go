package flows

import (
	"strconv"
	"time"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// Serving is which of the flows this service serves, by the settings it was started
// with. The services that answer the steps don't know that: they give a time to
// whatever follows from what they did, and one for an object that isn't served here is
// left out: the clock still runs that work itself, or (a league's, the metrics proxy's
// jobs) it hasn't begun.
type Serving struct {
	GameNights bool // Night, Morning, Calendar and Engine
	Sources    bool // Source, NewsReader, LateScratch, Team, and the calendar's pre-game
	Leagues    bool // League
	Metrics    bool // the calendar's three jobs of the metrics proxy
}

// takes says whether the object is served here, and whether this build has it at all.
func (s Serving) takes(object, key string) (served, known bool) {
	switch object {
	case backend.PickupObject, backend.LaneObject, backend.AskObject:
		return true, true
	case dataplatform.NightObject, MorningObject:
		return s.GameNights, true
	case backend.CalendarObject:
		switch key {
		case preGameJob:
			return s.GameNights && s.Sources, true
		case warningsJob, cleanUpJob, silenceJob:
			return s.GameNights && s.Metrics, true
		}
		return s.GameNights, true
	case dataplatform.SourceObject, NewsReaderObject, backend.TeamObject:
		return s.Sources, true
	case backend.LeagueObject:
		return s.Leagues, true
	}
	return false, false
}

// lists are the keys of Timers whose lists the timers here are set from.
func (s Serving) lists() []string {
	lists := []string{rowsKey}
	if s.GameNights {
		lists = append(lists, gameNightsKey)
	}
	if s.GameNights && s.Metrics {
		lists = append(lists, metricsKey)
	}
	return lists
}

// time gives an object its time (timer.Time), if it is served here.
func (s Serving) time(ctx restate.ObjectContext, object, key string, at time.Time) {
	switch served, known := s.takes(object, key); {
	case served:
		sendTime(ctx, object, key, at)
	case known:
		ctx.Log().Debug("left out a time for an object that isn't served here", "object", object, "key", key)
	default:
		ctx.Log().Error("a time was given to an object this build doesn't have", "object", object, "key", key)
	}
}

// follow does what a look of the data platform's calls for elsewhere: the engine
// prices again, and each object named hears its time, its late scratch or what came in
// about its players. The caller times the object's own next look after that.
func (s Serving) follow(ctx restate.ObjectContext, object string, answer dataplatform.LookAnswer) {
	if answer.Reprice {
		poke(ctx, object+" "+restate.Key(ctx)+": "+answer.Did)
	}
	for _, due := range answer.Timed {
		s.time(ctx, string(due.Object), due.Key, due.DueAt)
	}
	if !s.Sources {
		return
	}
	for _, change := range answer.LateScratches {
		key := change.GameDate + "-" + strconv.Itoa(int(change.PlayerID))
		restate.ObjectSend(ctx, LateScratchObject, key, changedHandler).Send(scratched(change))
	}
	for _, heard := range answer.Heard {
		restate.ObjectSend(ctx, backend.TeamObject, strconv.Itoa(int(heard.TeamID)), hearHandler).Send(heardOf(heard))
	}
}

// scratched is a late scratch as the backend's step takes it.
func scratched(c dataplatform.LateScratch) backend.ScratchedPlayer {
	return backend.ScratchedPlayer{PlayerID: backend.NBAPlayerID(c.PlayerID), GameDate: c.GameDate, Verdict: string(c.Verdict),
		PreviousVerdict: (*string)(c.PreviousVerdict), Reason: c.Reason, Source: c.Source, ChangedAt: c.ChangedAt}
}

// heardOf is what came in for a team as the backend's step takes it.
func heardOf(h dataplatform.Heard) backend.LookAtTeam {
	verdicts, news := make([]backend.VerdictKey, 0, len(h.Verdicts)), make([]backend.NewsItemID, 0, len(h.News))
	for _, v := range h.Verdicts {
		verdicts = append(verdicts, backend.VerdictKey{PlayerID: backend.NBAPlayerID(v.PlayerID), GameDate: v.GameDate})
	}
	for _, id := range h.News {
		news = append(news, backend.NewsItemID(id))
	}
	return backend.LookAtTeam{Verdicts: verdicts, News: news}
}
