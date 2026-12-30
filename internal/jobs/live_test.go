package jobs

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"gofer/internal/config"
	"gofer/internal/pipeline"

	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/rs/zerolog"
)

// slate stands in for the data platform on one night: it lists its games, and answers a
// read with how they stand.
type slate struct {
	t      *testing.T
	list   []dataplatform.LiveGame // what the list says; nil: it isn't answered
	listed string                  // the list's answer as it is, in place of what list says
	night  *dataplatform.NightState
	answer string // a read's answer as it is, in place of what games says
	games  []dataplatform.LiveGame
	refuse bool     // the reads fail
	lists  int      // how often the list was asked for
	reads  []string // the games each read named
}

func (s *slate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method + " " + r.URL.Path {
	case "GET /v1/internal/live-games/nba":
		s.lists++
		if s.listed != "" {
			_, _ = io.WriteString(w, s.listed)
			return
		}
		if s.list == nil {
			http.Error(w, "down", http.StatusNotFound) // which isn't tried again
			return
		}
		_ = json.NewEncoder(w).Encode(dataplatform.LiveGamesResponse{Status: "success", Data: dataplatform.LiveGames{Games: s.list, Night: s.night}})
	case "POST /v1/internal/live-games/nba":
		var ask dataplatform.LiveGamesAsk
		if err := json.NewDecoder(r.Body).Decode(&ask); err != nil {
			s.t.Error(err)
		}
		names := ""
		for _, id := range ask.Games {
			names += string(id) + " "
		}
		s.reads = append(s.reads, strings.TrimSpace(names))
		if s.refuse {
			http.Error(w, "down", http.StatusNotFound)
			return
		}
		if s.answer != "" {
			_, _ = io.WriteString(w, s.answer)
			return
		}
		_ = json.NewEncoder(w).Encode(dataplatform.LiveStatsResponse{Status: "success", Data: dataplatform.LiveStatsData{Games: s.games}})
	default:
		s.t.Errorf("asked %s %s", r.Method, r.URL)
	}
}

func game(id string, starts time.Time, stands dataplatform.GameStands) dataplatform.LiveGame {
	return dataplatform.LiveGame{GameID: dataplatform.LiveGameID(id), StartsAt: &starts, Stands: stands}
}

const (
	ahead  = dataplatform.GameStandsAhead
	on     = dataplatform.GameStandsOn
	final  = dataplatform.GameStandsFinal
	stored = dataplatform.GameStandsStored
)

// clockOf is a live clock over the slate, with what it handed on.
type clockOf struct {
	*Live
	s      *slate
	took   []string
	nights []*dataplatform.NightState
}

func startLive(t *testing.T, s *slate) *clockOf {
	t.Helper()
	s.t = t
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	cfg := &config.Config{DataPlatformURL: srv.URL, PipelineAuth: "t", RequestTimeout: 2 * time.Second}
	c := &clockOf{s: s}
	c.Live = NewLive(nba, pipeline.NewClient(cfg, zerolog.Nop()), nil, func(a string) { c.took = append(c.took, a) },
		func(n *dataplatform.NightState) { c.nights = append(c.nights, n) }, zerolog.Nop())
	return c
}

// tick is what the scheduler does with both jobs at now, and returns the games it read.
func (c *clockOf) tick(now time.Time) string {
	c.s.reads = nil
	if c.listDue(now) {
		_ = c.readList(c.s.t.Context(), now)
	}
	if len(c.due(now)) > 0 {
		_ = c.readGames(c.s.t.Context(), now)
	}
	return strings.Join(c.s.reads, "; ")
}

// ticks runs the clock every five seconds of a stretch and counts its reads.
func (c *clockOf) ticks(from time.Time, stretch time.Duration) (reads int) {
	for at := from; at.Before(from.Add(stretch)); at = at.Add(5 * time.Second) {
		if c.tick(at) != "" {
			reads++
		}
	}
	return reads
}

var tip = time.Date(2026, time.December, 30, 0, 0, 0, 0, time.UTC) // 7 PM in New York

func TestEachGameIsReadFromHalfAnHourBeforeItsOwnTipUntilItIsStored(t *testing.T) {
	lateTip := tip.Add(3 * time.Hour)
	s := &slate{list: []dataplatform.LiveGame{game("early", tip, ahead), game("late", lateTip, ahead), game("tomorrow", tip.Add(24*time.Hour), ahead)}}
	c := startLive(t, s)

	steps := []struct {
		at     time.Time
		early  dataplatform.GameStands
		late   dataplatform.GameStands
		reads  string
		saying string
	}{
		{tip.Add(-31 * time.Minute), ahead, ahead, "", "too early for any"},
		{tip.Add(-30 * time.Minute), ahead, ahead, "early", "half an hour before its tip"},
		{tip.Add(2 * time.Hour), on, ahead, "early", "the late one is still ahead"},
		{lateTip.Add(-30 * time.Minute), final, ahead, "early late", "both in one call"},
		{lateTip, stored, on, "early late", "it says the early one is stored"},
		{lateTip.Add(5 * time.Second), stored, on, "late", "so that one isn't read again"},
		{lateTip.Add(3 * time.Hour), stored, stored, "late", "the last read of the night"},
		{lateTip.Add(3*time.Hour + 5*time.Second), stored, stored, "", "nothing on, no call"},
	}
	for _, step := range steps {
		s.games = []dataplatform.LiveGame{game("early", tip, step.early), game("late", lateTip, step.late)}
		if got := c.tick(step.at); got != step.reads {
			t.Errorf("%s: read %q, want %q (%s)", step.at.Format(time.TimeOnly), got, step.reads, step.saying)
		}
	}
	if s.lists != 1 || len(c.took) != 6 {
		t.Errorf("asked for the list %d times and handed on %d answers, want 1 and 6", s.lists, len(c.took))
	}
}

// A day without games is a day without a call, but for the list.
func TestADayWithoutGamesMakesNoCall(t *testing.T) {
	s := &slate{list: []dataplatform.LiveGame{}}
	c := startLive(t, s)
	if reads := c.ticks(time.Date(2026, time.December, 24, 13, 0, 0, 0, time.UTC), 24*time.Hour); reads != 0 || s.lists != 1 {
		t.Errorf("%d reads and %d lists, want none and one", reads, s.lists)
	}
}

func TestTheListIsAskedForAtTheStartEachDayAndEachMinuteUntilItIsAnswered(t *testing.T) {
	s := &slate{}
	c := startLive(t, s)
	start := time.Date(2026, time.December, 29, 22, 0, 0, 0, time.UTC)
	if c.ticks(start, 3*time.Minute); s.lists != 3 {
		t.Fatalf("asked %d times in three minutes without an answer, want 3", s.lists)
	}
	s.list = []dataplatform.LiveGame{game("tonight", tip, ahead)}
	s.games = s.list
	if c.ticks(start.Add(3*time.Minute), time.Hour); s.lists != 4 {
		t.Fatalf("asked %d times, want once more and no more after the answer", s.lists)
	}

	// The next day's list isn't answered at first: the clock goes by the one it has.
	s.list = nil
	morning := time.Date(2026, time.December, 30, 13, 0, 0, 0, time.UTC)
	c.set(game("matinee", morning, on))
	if c.listDue(morning.Add(-time.Second)) || !c.listDue(morning) {
		t.Error("the day's list is due at 13:00 UTC")
	}
	s.games = []dataplatform.LiveGame{game("matinee", morning, on)}
	if got := c.tick(morning); got != "tonight matinee" && got != "matinee tonight" {
		t.Errorf("without a new list it read %q", got)
	}
	s.list = []dataplatform.LiveGame{game("another", morning, on)}
	if got := c.tick(morning.Add(time.Minute)); got != "another" {
		t.Errorf("after the new list it read %q", got)
	}
}

// The list may take the last game off between the scheduler's look at the clock and the read.
func TestAReadWithNoGameLeftMakesNoCall(t *testing.T) {
	c := startLive(t, &slate{list: []dataplatform.LiveGame{}})
	if err := c.readGames(t.Context(), tip); err != nil || len(c.s.reads) != 0 {
		t.Errorf("it made the reads %q, error %v", c.s.reads, err)
	}
}

// An answer without a list in it takes nothing off the clock, which asks again a minute later.
func TestAListThatIsNoneLeavesTheGamesAsTheyWere(t *testing.T) {
	for _, answer := range []string{
		`{"status":"error","message":"the games could not be read","data":null}`,
		`{"status":"error","message":"the games could not be read","data":{"games":[]}}`,
		`{"status":"success","message":"","data":null}`,
		`not json`,
	} {
		tonight := []dataplatform.LiveGame{game("tonight", tip, on)}
		s := &slate{list: tonight, games: tonight}
		c := startLive(t, s)
		c.tick(tip)
		morning := time.Date(2026, time.December, 30, liveListHour, 0, 0, 0, time.UTC)
		s.listed = answer
		if got := c.tick(morning); got != "tonight" || s.lists != 2 {
			t.Errorf("after %s it read %q, asked for the list %d times", answer, got, s.lists)
		}
		if c.listDue(morning.Add(liveListRetry-time.Second)) || !c.listDue(morning.Add(liveListRetry)) {
			t.Errorf("after %s the list isn't due again a minute later", answer)
		}
	}
}

// A clock that starts once the night is over reads nothing, and tells the night's flow all the same.
func TestTheListTellsOfTheNight(t *testing.T) {
	over := &dataplatform.NightState{Night: "2026-12-29", Final: true}
	c := startLive(t, &slate{list: []dataplatform.LiveGame{game("over", tip, stored)}, night: over})
	if got := c.tick(tip.Add(4 * time.Hour)); got != "" {
		t.Errorf("read %q", got)
	}
	if len(c.nights) != 1 || c.nights[0].Night != over.Night || !c.nights[0].Final {
		t.Errorf("told of %v", c.nights)
	}
}

func TestAGameThatIsMovedIsWaitedForAndOneThatIsGoneIsLetGoOf(t *testing.T) {
	s := &slate{list: []dataplatform.LiveGame{game("moved", tip, ahead), game("gone", tip, ahead), game("same", tip, ahead)}}
	c := startLive(t, s)
	later := tip.Add(48 * time.Hour)
	untimed := dataplatform.LiveGame{GameID: "same", Stands: ahead} // the preseason: nothing stored says when it starts
	s.games = []dataplatform.LiveGame{game("moved", later, ahead), untimed, game("added", tip.Add(time.Hour), ahead),
		{GameID: "unknown", Stands: ahead}}
	if got := c.tick(tip); got != "gone moved same" {
		t.Fatalf("read %q", got)
	}
	if got := c.tick(tip.Add(5 * time.Second)); got != "same" {
		t.Errorf("then read %q, want the one that is still tonight's", got)
	}
	if got := c.due(tip.Add(30 * time.Minute)); !slices.Equal(got, []dataplatform.LiveGameID{"added", "same"}) {
		t.Errorf("half an hour later %q are due, want the one the answer added too", got)
	}
	if got := c.due(later.Add(-30 * time.Minute)); !slices.Contains(got, "moved") {
		t.Errorf("at its new start %q are due", got)
	}
}

// A game that is called off is asked for less often once it is an hour late, until the day turns
// or its new date is stored. One that begins late is found within five minutes.
func TestAGameThatDoesNotBeginIsAskedForLessOften(t *testing.T) {
	s := &slate{list: []dataplatform.LiveGame{game("off", tip, ahead)}}
	s.games = s.list
	c := startLive(t, s)
	if reads := c.ticks(tip.Add(50*time.Minute), 10*time.Minute); reads != 120 {
		t.Errorf("%d reads in the ten minutes before it is an hour late, want every tick's 120", reads)
	}
	if reads := c.ticks(tip.Add(61*time.Minute), time.Hour); reads != 12 {
		t.Errorf("%d reads in an hour after that, want 12", reads)
	}
	s.games = []dataplatform.LiveGame{game("off", tip, on)}
	if reads := c.ticks(tip.Add(121*time.Minute), 10*time.Minute); reads < 60 {
		t.Errorf("%d reads in ten minutes once it is on, want every tick's from the first look", reads)
	}
}

// A read that failed, or one that couldn't say how the games stand, changes nothing: the next tick asks again.
func TestAnAnswerThatDoesNotSayLeavesTheGamesAsTheyWere(t *testing.T) {
	s := &slate{list: []dataplatform.LiveGame{game("tonight", tip, ahead)}}
	c := startLive(t, s)
	s.refuse = true
	if c.tick(tip); len(c.took) != 0 {
		t.Errorf("handed on %q from a read that failed", c.took)
	}
	s.refuse = false
	for i, answer := range []string{
		`{"status":"error","message":"no box score could be read","data":{"pipeline_name":"live_game_stats","status":"failed","games":null}}`,
		`not json`,
	} {
		s.answer = answer
		if got := c.tick(tip.Add(time.Duration(i+1) * 5 * time.Second)); got != "tonight" || c.took[i] != answer {
			t.Errorf("read %q and handed on %q", got, c.took)
		}
	}
	s.answer = `{"status":"error","message":"one failed","data":{"pipeline_name":"live_game_stats","status":"failed","games":[]}}`
	if c.tick(tip.Add(15 * time.Second)); len(c.due(tip.Add(20*time.Second))) != 0 {
		t.Error("an answer that says there is no such game is gone by, also when the run failed")
	}
}
