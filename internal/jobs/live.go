package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"gofer/internal/pipeline"
	"gofer/internal/reporter"
	"gofer/internal/scheduler"
	"gofer/internal/task"

	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/rs/zerolog"
)

const (
	liveTick = "*/5 * * * * *" // both of a sport's jobs look this often, and rest when there is nothing to do

	liveListHour  = 13          // UTC: once a day, an hour after the schedule itself is read (schedule-sync)
	liveListRetry = time.Minute // after a list that wasn't answered

	// A game that hasn't begun this long after its start is late or was called off, and is
	// asked for every lateEvery until it begins or is taken off the night.
	late      = time.Hour
	lateEvery = 5 * time.Minute
)

// sport is what the clock needs to know of a sport to read its games while they are on.
type sport struct {
	key  string        // the sport in the data platform's routes
	job  string        // the name its reads are reported under
	path string        // where its games are read
	lead time.Duration // how long before its start a game is first read
	// stand reads how the games stand out of a read's answer: nil when the answer doesn't say.
	stand func(answer string) []dataplatform.LiveGame
}

var nba = sport{
	key:  "nba",
	job:  "live-stats",
	path: dataplatform.ReadNBAGamesPath(),
	lead: 30 * time.Minute, // the NBA puts a game's box score up 25 to 30 minutes before its tip
	stand: func(answer string) []dataplatform.LiveGame {
		var got dataplatform.LiveStatsResponse
		_ = json.Unmarshal([]byte(answer), &got)
		return got.Data.Games
	},
}

// Live is the clock of one sport's live games: it alone decides when a game is read. It
// asks the data platform which games are coming, when this process starts and once a day,
// and reads each from a little before its own start, every five seconds, naming the ones
// it wants. An answer says how the games stand after it. One that is stored for good is let
// go of, and one that was moved is waited for at its new start. With no game on there is no
// call at all.
//
// It keeps the games in memory only: a clock that starts anew asks for the list and is
// where the last one was. They go by their ids, since one day can have two games of a team.
type Live struct {
	sport sport
	list  *task.TriggerTask
	read  *task.TriggerTask
	// took gets each read's answer, and night where the list says the night stands. Both
	// must return at once.
	took  func(answer string)
	night func(*dataplatform.NightState)

	mu     sync.Mutex
	games  map[dataplatform.LiveGameID]*liveGame // those still to be read
	listed time.Time                             // when the list was last had
	tried  time.Time                             // when it was last asked for
}

type liveGame struct {
	starts time.Time
	stands dataplatform.GameStands
	asked  time.Time // when it was last asked for
}

// NewLive makes the clock of a sport's games, which calls the data platform through client.
func NewLive(sport sport, client *pipeline.Client, rep *reporter.Reporter, took func(answer string),
	night func(*dataplatform.NightState), log zerolog.Logger) *Live {
	call := func(method, path, job string) *task.TriggerTask {
		return &task.TriggerTask{Client: client, Method: method, Endpoint: path, JobName: job, Reporter: rep,
			Log: log.With().Str("job", job).Logger()}
	}
	list := call("GET", dataplatform.ListLiveGamesPath(sport.key), "live-games")
	list.CheckStatus = true // a list that says "error" would empty the clock
	return &Live{
		sport: sport,
		list:  list,
		read:  call("POST", sport.path, sport.job),
		took:  took,
		night: night,
		games: map[dataplatform.LiveGameID]*liveGame{},
	}
}

// Jobs are the two the scheduler runs: the list, and the reads of what is on it.
func (l *Live) Jobs() []scheduler.JobDef {
	job := func(name string, rest func(time.Time) bool, run func(context.Context, time.Time) error) scheduler.JobDef {
		return scheduler.JobDef{
			Name:        name,
			Schedule:    liveTick,
			WithSeconds: true,
			Singleton:   true,
			Rest:        rest,
			Task:        liveJob{name: name + ":" + l.sport.key, run: run},
		}
	}
	return []scheduler.JobDef{
		job(l.list.JobName, func(now time.Time) bool { return !l.listDue(now) }, l.readList),
		job(l.read.JobName, func(now time.Time) bool { return len(l.due(now)) == 0 }, l.readGames),
	}
}

type liveJob struct {
	name string
	run  func(context.Context, time.Time) error
}

func (j liveJob) Name() string                  { return j.name }
func (j liveJob) Run(ctx context.Context) error { return j.run(ctx, time.Now()) }

// listDue says whether the list is to be asked for: there is none since the day's hour for it.
func (l *Live) listDue(now time.Time) bool {
	hour := now.UTC().Truncate(24 * time.Hour).Add(liveListHour * time.Hour)
	if hour.After(now) {
		hour = hour.AddDate(0, 0, -1)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.listed.Before(hour) && now.Sub(l.tried) >= liveListRetry
}

// readList asks which games are coming. Until it is answered the clock goes by the list it has.
func (l *Live) readList(ctx context.Context, now time.Time) error {
	l.mu.Lock()
	l.tried = now
	l.mu.Unlock()
	answer, err := l.list.Ask(ctx, nil)
	if err != nil {
		return err
	}
	var got dataplatform.LiveGamesResponse
	if err := json.Unmarshal([]byte(answer), &got); err != nil {
		return err
	}
	if got.Data.Games == nil { // a day without games is an empty list
		return errors.New("the answer has no list of games")
	}
	l.mu.Lock()
	l.listed = now
	clear(l.games)
	for _, game := range got.Data.Games {
		l.set(game)
	}
	l.mu.Unlock()
	// The last game may have ended while no clock ran: then nothing is read, and this alone
	// tells the night's flow.
	if got.Data.Night != nil {
		l.night(got.Data.Night)
	}
	return nil
}

// due are the games to read now.
func (l *Live) due(now time.Time) []dataplatform.LiveGameID {
	l.mu.Lock()
	defer l.mu.Unlock()
	var ids []dataplatform.LiveGameID
	for id, game := range l.games {
		since := now.Sub(game.starts)
		if since < -l.sport.lead ||
			game.stands == dataplatform.GameStandsAhead && since > late && now.Sub(game.asked) < lateEvery {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// readGames has the games that are due read, and goes by how the answer says they stand.
func (l *Live) readGames(ctx context.Context, now time.Time) error {
	ids := l.due(now)
	if len(ids) == 0 { // the list took the last one off since the scheduler looked
		return nil
	}
	l.mu.Lock()
	for _, id := range ids {
		if game := l.games[id]; game != nil {
			game.asked = now
		}
	}
	l.mu.Unlock()
	body, err := json.Marshal(dataplatform.LiveGamesAsk{Games: ids})
	if err != nil {
		return err
	}
	answer, err := l.read.Ask(ctx, body)
	if err != nil {
		return err // logged and reported by the call; the next tick asks again
	}
	if games := l.sport.stand(answer); games != nil {
		l.stood(ids, games)
	}
	l.took(answer)
	return nil
}

// stood takes how the games stand after a read of ids. One that was asked for and isn't
// among them is no game of the night's any more.
func (l *Live) stood(ids []dataplatform.LiveGameID, games []dataplatform.LiveGame) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		if !slices.ContainsFunc(games, func(game dataplatform.LiveGame) bool { return game.GameID == id }) {
			delete(l.games, id)
		}
	}
	for _, game := range games {
		l.set(game)
	}
}

// set keeps one game as an answer has it. The caller holds the lock.
func (l *Live) set(game dataplatform.LiveGame) {
	if game.Stands == dataplatform.GameStandsStored {
		delete(l.games, game.GameID)
		return
	}
	known := l.games[game.GameID]
	if known == nil {
		if game.StartsAt == nil { // nothing says when to read it
			return
		}
		known = &liveGame{}
		l.games[game.GameID] = known
	}
	if game.StartsAt != nil {
		known.starts = *game.StartsAt
	}
	known.stands = game.Stands
}
