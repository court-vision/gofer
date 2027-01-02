package flows

// The outside sources and what follows from them end to end (e2e_test.go starts Restate
// and serves them): Source, NewsReader, LateScratch, Team, the calendar's pre-game and
// Account. What only the flows send each other is set off as it is in life, by what a
// source's look answers, so each test has a source of its own.

import (
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gofer/internal/ingress"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/court-vision/typestry/go/metrics"
)

func text(s string) *string { return &s }

// held is what an answer waits for (after), and what lets it go: the test, or its end, so
// that one that fails before it gets there leaves no answer waiting.
func held(t *testing.T) (until chan struct{}, letGo func()) {
	until = make(chan struct{})
	letGo = sync.OnceFunc(func() { close(until) })
	t.Cleanup(letGo)
	return until, letGo
}

// tick sends a source its beat, as the clock does.
func tick(t *testing.T, source string) time.Time {
	t.Helper()
	at := time.Now().UTC()
	if err := ingress.New(ingressAt, testToken).Send(t.Context(), ingress.Message{Object: dataplatform.SourceObject, Key: source,
		Handler: dataplatform.SourceTickCommand, Body: dataplatform.Tick{At: at}}); err != nil {
		t.Fatal(err)
	}
	return at
}

// bodies reads what a scripted route was sent.
func bodies[A any](t *testing.T, fake *fakeBackend, path string) []A {
	t.Helper()
	var all []A
	for _, raw := range fake.askedOf(path) {
		var one A
		if err := json.Unmarshal([]byte(raw), &one); err != nil {
			t.Fatalf("%s: %s", err, raw)
		}
		all = append(all, one)
	}
	return all
}

func sourceEndToEnd(t *testing.T, platform *fakeBackend) {
	path := dataplatform.LookAtSourcePath(ingress.SourceAvailability)
	state := func() map[string]string {
		return stateOf(t, dataplatform.SourceObject, ingress.SourceAvailability)
	}
	asked := func() int { return len(platform.askedOf(path)) }

	t.Run("beats behind a long look are one look, and the mark is kept until an answer moves it", func(t *testing.T) {
		until, answer := held(t)
		platform.answers(path,
			after{until, dataplatform.LookAnswer{Did: "read the injury report", Mark: text("m1")}},
			http.StatusBadGateway,
			dataplatform.LookAnswer{Did: "nothing due"}, // no mark: the one held stands
			dataplatform.LookAnswer{Did: "read ESPN's list", Mark: text("m2")})
		first := tick(t, ingress.SourceAvailability)
		waitUntil(t, "the first look", func() bool { return asked() == 1 })
		for range 4 {
			tick(t, ingress.SourceAvailability)
		}
		time.Sleep(time.Second)
		if asked() != 1 {
			t.Fatalf("%d looks at once", asked())
		}
		answer()
		waitUntil(t, "the look after it, and its retry", func() bool { return asked() == 3 })
		waitUntil(t, "nothing timed", func() bool { s := state(); return s["timer"] == "" && s["mark"] == `"m1"` })
		time.Sleep(2 * time.Second) // four beats, one look (and the retry of the one that failed)
		if asked() != 3 {
			t.Fatalf("%d looks, want 3", asked())
		}
		tick(t, ingress.SourceAvailability)
		waitUntil(t, "the mark moved", func() bool { return state()["mark"] == `"m2"` })

		var marks []string
		looks := bodies[dataplatform.Look](t, platform, path)
		for _, look := range looks {
			if look.Mark == nil {
				marks = append(marks, "none")
			} else {
				marks = append(marks, *look.Mark)
			}
		}
		if want := []string{"none", "m1", "m1", "m1"}; !slices.Equal(marks, want) {
			t.Fatalf("the looks were sent the marks %q, want %q", marks, want)
		}
		if looks[0].DueAt == nil || !looks[0].DueAt.Equal(first.Truncate(time.Second)) {
			t.Fatalf("due_at = %v, want the beat's, %s", looks[0].DueAt, first)
		}
	})

	t.Run("a beat has to be signed, and for a source there is", func(t *testing.T) {
		raw, _ := json.Marshal(dataplatform.Tick{At: time.Now()})
		if status, out := sendTo(t, dataplatform.SourceObject, ingress.SourceAvailability, dataplatform.SourceTickCommand, raw, "", ""); status != http.StatusUnauthorized {
			t.Fatalf("unsigned: %d %s", status, out)
		}
		if status, out := sendTo(t, dataplatform.SourceObject, "weather", dataplatform.SourceTickCommand, raw, "",
			ingress.SignCommand(testToken, dataplatform.SourceObject, "weather", dataplatform.SourceTickCommand, raw)); status < 400 {
			t.Fatalf("an unknown source: %d %s", status, out)
		}
	})

	t.Run("news to read goes to the reader, whose claims go back to the source", func(t *testing.T) {
		schedule, reader := dataplatform.LookAtSourcePath(ingress.SourceSchedule), dataplatform.LookAtUnreadNewsPath()
		timed := func(object dataplatform.TimedObject, key string) []dataplatform.Timer {
			return []dataplatform.Timer{{Object: object, Key: key, DueAt: time.Now().UTC()}}
		}
		platform.answers(schedule, dataplatform.LookAnswer{Did: "stored 3 items", Mark: text("7"), Timed: timed(dataplatform.TimedObjectNewsReader, "nba")},
			dataplatform.LookAnswer{Did: "passed on a verdict"})
		platform.answers(reader, dataplatform.LookAnswer{Did: "2 left", DueAt: soon(time.Second), Mark: text("r")},
			dataplatform.LookAnswer{Did: "wrote a claim", Timed: timed(dataplatform.TimedObjectSource, ingress.SourceSchedule)})
		tick(t, ingress.SourceSchedule)
		waitUntil(t, "the source looking again", func() bool { return len(platform.askedOf(schedule)) == 2 })
		if n := len(platform.askedOf(reader)); n != 2 {
			t.Fatalf("the reader ran %d times", n)
		}
		waitUntil(t, "only their marks held", func() bool {
			return reflect.DeepEqual(stateOf(t, NewsReaderObject, "nba"), map[string]string{"mark": `"r"`}) &&
				reflect.DeepEqual(stateOf(t, dataplatform.SourceObject, ingress.SourceSchedule), map[string]string{"mark": `"7"`})
		})
	})
}

func lateScratchEndToEnd(t *testing.T, platform, fake *fakeBackend) {
	source, path := dataplatform.LookAtSourcePath(ingress.SourceNews), backend.AnswerLateScratchPath()
	const wembysID, night = 1641705, "2026-12-25"
	key := night + "-1641705"
	at := time.Now().UTC().Truncate(time.Millisecond)
	change := func(verdict dataplatform.Verdict, changed time.Duration) dataplatform.LateScratch {
		was := dataplatform.VerdictQuestionable
		return dataplatform.LateScratch{PlayerID: wembysID, GameDate: night, Verdict: verdict, PreviousVerdict: &was,
			Reason: text("left calf soreness"), Source: text("nba_report"), ChangedAt: at.Add(changed)}
	}
	found := func(changes ...dataplatform.LateScratch) dataplatform.LookAnswer {
		return dataplatform.LookAnswer{Did: "read the injury report", LateScratches: changes}
	}
	asked := func() int { return len(fake.askedOf(path)) }
	cleared := func() bool { return len(stateOf(t, LateScratchObject, key)) == 0 }

	until, answer := held(t)
	out, back := change(dataplatform.VerdictOut, time.Second), change(dataplatform.VerdictAvailable, 2*time.Second)
	older := change(dataplatform.VerdictDoubtful, 0)
	platform.answers(source, found(out), found(back, older, back))
	fake.answers(path,
		after{until, backend.ScratchAnswer{Outcome: backend.ScratchOutcomeAgain, Teams: 1, DueAt: soon(time.Hour)}},
		http.StatusServiceUnavailable,
		backend.ScratchAnswer{Outcome: backend.ScratchOutcomeAgain, DueAt: soon(time.Second)},
		backend.ScratchAnswer{Outcome: backend.ScratchOutcomeAnswered, Teams: 2, Applied: 1, Emailed: 2},
		backend.ScratchAnswer{Outcome: backend.ScratchOutcomeKnown})
	tick(t, ingress.SourceNews)
	waitUntil(t, "the first change being answered", func() bool { return asked() == 1 })
	tick(t, ingress.SourceNews) // he is back, while the backend is still at it
	waitUntil(t, "the second look", func() bool { return len(platform.askedOf(source)) == 2 })
	time.Sleep(500 * time.Millisecond)
	answer()
	waitUntil(t, "the newest answered", func() bool { return asked() == 4 && cleared() })

	var got []string
	for _, said := range bodies[backend.ScratchedPlayer](t, fake, path) {
		got = append(got, said.Verdict+" "+said.ChangedAt.Sub(at).String())
		if said.PlayerID != wembysID || said.GameDate != night || *said.PreviousVerdict != "questionable" || *said.Reason != "left calf soreness" ||
			*said.Source != "nba_report" {
			t.Fatalf("sent %+v", said)
		}
	}
	// Once each for the change that was replaced and, till it was answered, the one that holds
	if want := []string{"out 1s", "available 2s", "available 2s", "available 2s"}; !slices.Equal(got, want) {
		t.Fatalf("asked for %q, want %q", got, want)
	}

	// Passed on again later: the backend knows it
	platform.answers(source, found(back))
	tick(t, ingress.SourceNews)
	waitUntil(t, "the repeat asked for and let go", func() bool { return asked() == 5 && cleared() })
}

func teamEndToEnd(t *testing.T, platform, fake *fakeBackend) {
	source := dataplatform.LookAtSourcePath(ingress.SourceProfiles)
	key, team := teamID()
	path := backend.LookAtTeamPath(key)
	state := func() map[string]string { return stateOf(t, backend.TeamObject, key) }
	asked := func() int { return len(fake.askedOf(path)) }
	verdict := func(player dataplatform.NBAPlayerID) dataplatform.VerdictKey {
		return dataplatform.VerdictKey{PlayerID: player, GameDate: "2026-12-25"}
	}
	// The first and the last look say what came in, and the backend whose it is; the one between is
	// a data platform's that says whose it is itself
	heard := func(verdicts []dataplatform.VerdictKey, news ...dataplatform.NewsItemID) dataplatform.LookAnswer {
		return dataplatform.LookAnswer{Did: "stored", Heard: []dataplatform.Heard{{TeamID: dataplatform.TeamID(team), Verdicts: verdicts, News: news}}}
	}
	cameIn := func(verdicts []dataplatform.VerdictKey, news ...dataplatform.NewsItemID) dataplatform.LookAnswer {
		return dataplatform.LookAnswer{Did: "stored", CameIn: &dataplatform.CameIn{Verdicts: verdicts, News: news}}
	}
	theirs := func(verdicts []backend.VerdictKey, news ...backend.NewsItemID) backend.FactsAnswer {
		return backend.FactsAnswer{Did: "one team", Timed: []backend.Timer{},
			Heard: []backend.HeardByTeam{{TeamID: backend.TeamID(team), Heard: backend.LookAtTeam{Verdicts: verdicts, News: news}}}}
	}
	facts := func() []string { return fake.askedOf(backend.TakeFactsPath()) }
	until, answer := held(t)
	platform.answers(source, cameIn([]dataplatform.VerdictKey{verdict(1)}, 11, 90),
		heard([]dataplatform.VerdictKey{verdict(1), verdict(2)}, 12), cameIn(nil, 12, 13),
		dataplatform.LookAnswer{Did: "the schedule moved", CameIn: &dataplatform.CameIn{ScheduleMoved: true}})
	later, _ := teamID()
	fake.answers(backend.TakeFactsPath(),
		http.StatusNotFound, // a build from before the route, which a deploy leaves up for a moment
		theirs([]backend.VerdictKey{{PlayerID: 1, GameDate: "2026-12-25"}}, 11),
		theirs([]backend.VerdictKey{}, 12, 13),
		backend.FactsAnswer{Did: "one team looks again", Heard: []backend.HeardByTeam{},
			Timed: []backend.Timer{{Object: backend.TimedObjectTeam, Key: later, DueAt: *soon(time.Hour)}}})
	fake.answers(path,
		after{until, backend.TeamAnswer{Did: "recorded 2 events", DueAt: soon(time.Hour)}},
		http.StatusServiceUnavailable,
		backend.TeamAnswer{Did: "started a check-in", DueAt: soon(time.Hour)},
		backend.TeamAnswer{Did: "Dime doesn't run it"})

	tick(t, ingress.SourceProfiles)
	waitUntil(t, "the first look", func() bool { return asked() == 1 })
	for n := range 2 { // more comes in while it runs
		tick(t, ingress.SourceProfiles)
		waitUntil(t, "the source read", func() bool { return len(platform.askedOf(source)) == n+2 })
	}
	waitUntil(t, "the backend asked whose it is", func() bool { return len(facts()) == 3 })
	time.Sleep(500 * time.Millisecond)
	answer()
	waitUntil(t, "a look with what came during the first, and its retry", func() bool { return asked() == 3 })
	waitUntil(t, "nothing left unsaid, and the next look timed", func() bool { s := state(); return s["heard"] == "" && dueIn(s) > 50*time.Minute })

	// The check-in ends: the backend says look
	told := callOn[backend.Told](t, backend.TeamObject, key, backend.TeamLookCommand, backend.Look{Why: "check-in 3 ended"}, "")
	if told.DueAt == nil || time.Since(*told.DueAt) > 10*time.Second {
		t.Fatalf("told = %+v", told)
	}
	waitUntil(t, "a team Dime no longer runs let go", func() bool { return asked() == 4 && len(state()) == 0 })
	if got, want := fake.askedOf(path), []string{
		`{"verdicts":[{"player_id":1,"game_date":"2026-12-25"}],"news":[11]}`,
		`{"verdicts":[{"player_id":1,"game_date":"2026-12-25"},{"player_id":2,"game_date":"2026-12-25"}],"news":[12,13]}`,
		`{"verdicts":[{"player_id":1,"game_date":"2026-12-25"},{"player_id":2,"game_date":"2026-12-25"}],"news":[12,13]}`,
		`{"verdicts":[],"news":[]}`,
	}; !slices.Equal(got, want) {
		t.Fatalf("looked with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	// The schedule moves: the teams whose times rest on it are given theirs
	tick(t, ingress.SourceProfiles)
	waitUntil(t, "a team's time", func() bool { return dueIn(stateOf(t, backend.TeamObject, later)) > 50*time.Minute })
	if got, want := facts(), []string{
		`{"verdicts":[{"player_id":1,"game_date":"2026-12-25"}],"news":[11,90],"schedule_moved":false}`,
		`{"verdicts":[{"player_id":1,"game_date":"2026-12-25"}],"news":[11,90],"schedule_moved":false}`,
		`{"verdicts":[],"news":[12,13],"schedule_moved":false}`,
		`{"verdicts":[],"news":[],"schedule_moved":true}`,
	}; !slices.Equal(got, want) {
		t.Fatalf("asked whose\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	raw, _ := json.Marshal(backend.Look{Why: "?"})
	if status, out := sendTo(t, backend.TeamObject, key, backend.TeamLookCommand, raw, "", ""); status != http.StatusUnauthorized {
		t.Fatalf("unsigned: %d %s", status, out)
	}
}

func accountEndToEnd(t *testing.T, platform, fake *fakeBackend) {
	user, _ := teamID()
	path, values := backend.WriteSettingsPath(user), json.RawMessage(`{"alert_minutes_before":45}`)
	save := backend.TakeSettings{Kind: backend.SettingsKindAccount, Values: values, AskedAt: time.Now().UTC()}
	saves := func(t *testing.T, handler string, cmd any, once string) backend.SettingsAnswer {
		t.Helper()
		got := callOn[backend.SettingsAnswer](t, backend.AccountObject, user, handler, cmd, once)
		if got.Timed == nil {
			t.Fatal("timed is null, which the backend can't read")
		}
		return got
	}

	t.Run("saved, and what follows from it looks again", func(t *testing.T) {
		key, _ := teamID()
		preGame := dataplatform.LookAtCalendarPath(preGameJob)
		now := time.Now().UTC()
		// Down, and then with a token of its own in the middle of a deploy: neither ends a save that somebody was told is in
		fake.answers(path, http.StatusBadGateway, http.StatusUnauthorized, backend.SettingsAnswer{Outcome: backend.SettingsOutcomeSaved, Timed: []backend.Timer{
			{Object: backend.TimedObjectTeam, Key: key, DueAt: now}, {Object: backend.TimedObjectCalendar, Key: preGameJob, DueAt: now}}})
		fake.answers(backend.LookAtTeamPath(key), backend.TeamAnswer{Did: "nothing due", DueAt: soon(time.Hour)})
		// Eight teams a look: more are due, then one is in a second, then none for an hour
		platform.answers(preGame, dataplatform.LookAnswer{Did: "8 teams", DueAt: soon(0), Mark: text(`{"24":"retry"}`)},
			dataplatform.LookAnswer{Did: "2 teams", DueAt: soon(2 * time.Second)}, dataplatform.LookAnswer{Did: "1 team", DueAt: soon(time.Hour)})
		if got := saves(t, backend.AccountTakeCommand, save, "save-"+user); got.Outcome != backend.SettingsOutcomeSaved || len(got.Timed) != 2 {
			t.Fatalf("save = %+v", got)
		}
		sent := bodies[backend.TakeSettings](t, fake, path)
		if len(sent) != 3 || !reflect.DeepEqual(sent[0], save) || !reflect.DeepEqual(sent[2], save) {
			t.Fatalf("sent %+v", sent)
		}
		calendar := func() map[string]string { return stateOf(t, backend.CalendarObject, preGameJob) }
		waitUntil(t, "the team looked at", func() bool { return len(fake.askedOf(backend.LookAtTeamPath(key))) == 1 })
		waitUntil(t, "pre-game gone round", func() bool { return len(platform.askedOf(preGame)) == 3 && dueIn(calendar()) > 50*time.Minute })
		if looks := bodies[dataplatform.Look](t, platform, preGame); looks[0].Mark != nil || looks[2].Mark == nil || *looks[2].Mark != `{"24":"retry"}` {
			t.Fatalf("looked with %+v", looks)
		}

		// A team is added: the backend has it look now
		if told := callOn[backend.Told](t, backend.CalendarObject, preGameJob, backend.CalendarLookCommand, backend.Look{Why: "a team was added"}, ""); told.DueAt == nil {
			t.Fatalf("told = %+v", told)
		}
		waitUntil(t, "the look asked for", func() bool { return len(platform.askedOf(preGame)) == 4 })
		raw, _ := json.Marshal(backend.Look{Why: "?"})
		if status, out := sendTo(t, backend.CalendarObject, preGameJob, backend.CalendarLookCommand, raw, "", ""); status != http.StatusUnauthorized {
			t.Fatalf("unsigned: %d %s", status, out)
		}

		// The same save sent twice is one
		if saves(t, backend.AccountTakeCommand, save, "save-"+user); len(fake.askedOf(path)) != 3 {
			t.Fatalf("saved again: %d calls", len(fake.askedOf(path)))
		}
	})

	t.Run("refused, with why", func(t *testing.T) {
		why := backend.SettingsRefusal{StatusCode: 409, ErrorCode: "AUTOPILOT_LIMIT", Message: "Dime already runs two teams"}
		fake.answers(path, backend.SettingsAnswer{Outcome: backend.SettingsOutcomeRefused, Error: &why, Timed: []backend.Timer{}})
		if got := saves(t, backend.AccountTakeCommand, save, ""); got.Outcome != backend.SettingsOutcomeRefused || got.Error == nil || *got.Error != why {
			t.Fatalf("save = %+v", got)
		}
	})

	t.Run("as it was sent before, a save is late once its caller has stopped waiting, or when the step refuses it", func(t *testing.T) {
		before := backend.SaveSettingsPath(user)
		for _, c := range []struct {
			goodFor time.Duration
			said    any
			outcome backend.SettingsOutcome
			calls   int
		}{
			{13 * time.Second, backend.SettingsAnswer{Outcome: backend.SettingsOutcomeSaved, Timed: []backend.Timer{}}, backend.SettingsOutcomeSaved, 1},
			{-time.Second, http.StatusServiceUnavailable, backend.SettingsOutcomeLate, 0},
			{13 * time.Second, http.StatusUnauthorized, backend.SettingsOutcomeLate, 1},
		} {
			fake.answers(before, c.said)
			cmd := backend.SaveSettings{Kind: backend.SettingsKindAccount, Values: values, GoodUntil: *soon(c.goodFor)}
			if got := saves(t, backend.AccountSaveCommand, cmd, ""); got.Outcome != c.outcome || len(fake.askedOf(before)) != c.calls {
				t.Fatalf("%v: save = %+v after %d calls", c.said, got, len(fake.askedOf(before)))
			}
		}
	})

	t.Run("a save has to be signed", func(t *testing.T) {
		raw, _ := json.Marshal(save)
		for _, handler := range backend.AccountCommands {
			if status, out := sendTo(t, backend.AccountObject, user, handler, raw, "", ""); status != http.StatusUnauthorized {
				t.Fatalf("unsigned %s: %d %s", handler, status, out)
			}
		}
	})
}

func dayTurnEndToEnd(t *testing.T, platform, fake, proxy *fakeBackend) {
	key, _ := teamID()
	rows := func() int { return len(fake.askedOf(backend.ReadTimersPath())) }
	nights := func() int { return len(platform.askedOf(dataplatform.ReadTimersPath())) }
	measured := func() int { return len(proxy.askedOf(metrics.ReadTimersPath())) }
	proxy.answers(metrics.ReadTimersPath(), metricsTimers())
	platform.answers(dataplatform.LookAtCalendarPath(dayTurnJob), http.StatusBadGateway,
		dataplatform.LookAnswer{Did: "the day turned", DueAt: soon(24 * time.Hour)})
	league := newID()
	platform.answers(dataplatform.LookAtLeaguePath(league), dataplatform.LookAnswer{Did: "version 1", DueAt: soon(time.Hour)})
	platform.answers(dataplatform.ReadTimersPath(), dataplatform.Timers{Timers: []dataplatform.Timer{
		{Object: dataplatform.TimedObjectLeague, Key: league, DueAt: time.Now().UTC()}}}, dataplatform.Timers{Timers: []dataplatform.Timer{}})
	fake.answers(backend.ReadTimersPath(), backend.Timers{Timers: []backend.Timer{{Object: backend.TimedObjectTeam, Key: key, DueAt: *soon(time.Hour)}}})
	callOn[backend.Told](t, backend.CalendarObject, dayTurnJob, backend.CalendarLookCommand, backend.Look{Why: "a test"}, "")
	waitUntil(t, "every list read, twice each", func() bool { return rows() == 2 && nights() == 2 && measured() == 2 })
	waitUntil(t, "a team whose word was lost timed", func() bool { return dueIn(stateOf(t, backend.TeamObject, key)) > 50*time.Minute })
	waitUntil(t, "a league nobody has opened looked at", func() bool { return dueIn(stateOf(t, backend.LeagueObject, league)) > 50*time.Minute })
	if looks := bodies[dataplatform.Look](t, platform, dataplatform.LookAtLeaguePath(league)); len(looks) != 1 || looks[0].OpenUntil != nil {
		t.Fatalf("looked with %+v", looks)
	}
	time.Sleep(time.Second)
	if rows() != 2 || nights() != 2 || measured() != 2 { // and not for the look that failed
		t.Fatalf("read %d, %d and %d times", rows(), nights(), measured())
	}
}
