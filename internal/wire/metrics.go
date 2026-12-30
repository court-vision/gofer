package wire

import (
	"strings"
	"sync"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/dataplatform"
)

// What the wire measures beside its requests (metrics.Requests, in Handler). None
// has a rule: a wire nobody hears from shows in the requests of the clock, and a
// browser that goes is no fault. NewServer declares them: the clock has this package too,
// for the Forwarder, and measures neither.
var (
	pushes = sync.OnceValue(func() *metrics.Metric {
		return metrics.New(metrics.Spec{
			Name: "wire.push", Subject: "topic", Unit: "ms",
			About: "A change sent to the open tabs. Its value is how old it was by then: a sheet since the newest row on it was stored, a play since it happened on the court. A fantasy league's new version has none",
		})
	})
	streams = sync.OnceValue(func() *metrics.Metric {
		return metrics.New(metrics.Spec{
			Name: "wire.stream", Subject: "topics", Unit: "s",
			About: "An open tab's stream, as it ends. Its value is how long it was open. The wire ends one after ten minutes, and the tab opens the next",
		})
	})
)

// Why a stream ended: the label `end` of wire.stream.
const (
	endLeft    = "left"    // the browser went
	endLife    = "life"    // it ran its time
	endBehind  = "behind"  // it was cut, for not keeping up
	endClosing = "closing" // the wire is shutting down
)

// streamed notes a stream that ended.
func streamed(topics Topics, open time.Duration, end string) {
	more := []metrics.More{metrics.On(topics.String()), metrics.Value(open.Seconds()), metrics.Label("end", end)}
	if end == endBehind {
		streams().Refused("it fell behind", more...)
		return
	}
	streams().OK(more...)
}

// String says which kinds of topics these are, never which game or league: "sheet", "plays"
// (every game's), "game" (some games'), "league" (some fantasy leagues), or several
// with a + between.
func (t Topics) String() string {
	var kinds []string
	for _, kind := range []struct {
		name string
		has  bool
	}{{"sheet", t.Sheet}, {"plays", t.Plays}, {"game", len(t.Games) > 0}, {"league", len(t.Leagues) > 0}} {
		if kind.has {
			kinds = append(kinds, kind.name)
		}
	}
	return strings.Join(kinds, "+")
}

// newest keeps when each game's latest play happened, to tell a new play from an
// old one that the NBA corrected: a correction may come minutes later, and its age
// says nothing of how fast we are. The first change of a game after a start only
// says where the game is: it may be such a correction.
type newest map[dataplatform.NBAGameID]time.Time

// played is when the change's latest play happened, if it is a new one.
func (n newest) played(c dataplatform.PlaysChange) (time.Time, bool) {
	latest, known := n[c.GameID]
	is := false
	for _, play := range c.Plays {
		if play.HappenedAt != nil && play.HappenedAt.After(latest) {
			latest, is = *play.HappenedAt, true
		}
	}
	switch {
	case c.Final:
		delete(n, c.GameID)
	case is:
		n[c.GameID] = latest
	}
	return latest, is && known
}
