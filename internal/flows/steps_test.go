package flows

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"gofer/internal/ingress"
	"gofer/internal/reporter"

	measure "github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/court-vision/typestry/go/metrics"
	restate "github.com/restatedev/sdk-go"
	"github.com/rs/zerolog"
)

const wemby = 5104157 // Victor Wembanyama's ESPN id

func scheduleCmd(team backend.TeamID, in time.Duration) backend.SchedulePickup {
	addTeam := "SA"
	return backend.SchedulePickup{UserID: 11, TeamID: team, AddPlayerID: wemby, AddName: "Victor Wembanyama", AddTeam: &addTeam,
		ScoringPeriodID: 62, NBADate: "2026-12-22", NotBeforeAt: time.Now().UTC().Add(in)}
}

func TestAStepSendsTheTokenAndReadsTheAnswer(t *testing.T) {
	fake := newFakeBackend("tok")
	srv := httptest.NewServer(fake)
	defer srv.Close()
	b := NewBackend(srv.URL+"/", "tok", nil)

	got, err := b.WritePickup(context.Background(), "41", scheduleCmd(21, time.Hour))
	if err != nil || got.Outcome != backend.PickupOutcomeStored || rowOf(got).ID != "41" || got.DueAt == nil {
		t.Fatalf("write = %+v, %v", got, err)
	}
	got, err = b.CancelPickup(context.Background(), "41", backend.CancelPickup{TeamID: 99})
	if err != nil || got.Outcome != backend.PickupOutcomeNotFound || got.DueAt != nil {
		t.Fatalf("another team's cancel = %+v, %v", got, err)
	}
	got, err = b.AttemptPickup(context.Background(), "41")
	if err != nil || got.Outcome != backend.PickupOutcomeWaiting {
		t.Fatalf("attempt before it is due = %+v, %v", got, err)
	}
	if calls := fake.callsFor("41"); len(calls) != 3 {
		t.Fatalf("calls = %v", calls)
	}
}

// What the user chose, for a full lineup and for a player on waivers, reaches the backend's row as it was sent: a field
// that the types here didn't know would be dropped on the way without a word.
func TestAPickupsStartIsPassedOn(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	var cmd backend.SchedulePickup
	if err := json.Unmarshal([]byte(`{"add_name": "Victor Wembanyama", "start_over_idle": true, "claim_on_waivers": true}`), &cmd); err != nil {
		t.Fatal(err)
	}
	_, _ = NewBackend(srv.URL, "tok", nil).WritePickup(context.Background(), "41", cmd)
	var sent map[string]any
	if err := json.Unmarshal(body, &sent); err != nil || sent["start_over_idle"] != true || sent["claim_on_waivers"] != true {
		t.Fatalf("sent %s (%v)", body, err)
	}
}

// Each object serves every command our services send it, and what the flows send
// each other: no more and no fewer, since registration waits for exactly these.
func TestTheObjectsServeTheirCommands(t *testing.T) {
	for leagues, count := range map[bool]int{false: 18, true: 19} {
		services := Connect(Config{Leagues: leagues}, zerolog.Nop())
		served := map[string][]string{}
		for _, def := range services.Objects() {
			served[def.Name()] = slices.Sorted(maps.Keys(def.Handlers()))
		}
		want := map[string][]string{}
		for object, handlers := range services.Served() {
			want[object] = slices.Sorted(slices.Values(handlers))
		}
		if len(want) != count || !maps.EqualFunc(served, want, slices.Equal) {
			t.Fatalf("with the leagues %v: serves %v\nwant %v", leagues, served, want)
		}
	}
}

// The data platform lists the leagues whether or not they are served here.
func TestALeagueIsTimedOnlyWhereItIsServed(t *testing.T) {
	list := []dataplatform.Timer{{Object: dataplatform.TimedObjectLeague, Key: "3"}, {Object: dataplatform.TimedObjectPlan, Key: "night/2026-12-25"}}
	if got := (Timers{Leagues: true}).served(slices.Clone(list)); len(got) != 2 {
		t.Fatalf("on: %v", got)
	}
	if got := (Timers{}).served(slices.Clone(list)); len(got) != 1 || got[0].Object != dataplatform.TimedObjectPlan {
		t.Fatalf("off: %v", got)
	}
}

// Every object our services give a time takes one, and nothing else does. (The data platform's contract still
// lets it name Night and Morning, which it has given none since the plans.)
func TestWhatTakesATime(t *testing.T) {
	takes := []string{string(backend.TimedObjectPickup), string(backend.TimedObjectLane), string(backend.TimedObjectAsk),
		string(backend.TimedObjectCalendar), string(backend.TimedObjectTeam), string(dataplatform.TimedObjectSource), string(dataplatform.TimedObjectNewsReader),
		string(dataplatform.TimedObjectLeague), string(dataplatform.TimedObjectPlan)}
	for _, object := range append(slices.Collect(maps.Keys(Handlers)), "Season") {
		if got := takesTime(object); got != slices.Contains(takes, object) {
			t.Errorf("%s takes a time: %v", object, got)
		}
	}
}

// What a run of a job came to is measured under the job's name, with the id that the call
// carried; the steps of a command, reading the timers and asking about a league are nobody's job.
func TestAStepThatIsAJobsRunIsMeasured(t *testing.T) {
	platform, others := newFakeBackend("tok"), newFakeBackend("tok")
	here, there := httptest.NewServer(platform), httptest.NewServer(others)
	defer here.Close()
	defer there.Close()
	runs := measuredRuns(t)
	services := Connect(Config{BackendURL: there.URL, Token: "tok", DataPlatformURL: here.URL + "/", FeaturesURL: there.URL,
		FeaturesToken: "tok", MetricsURL: there.URL, MetricsToken: "tok"}, zerolog.Nop())
	ctx, look := context.Background(), dataplatform.Look{}

	platform.answers(dataplatform.RunPlannedPath("night", "2026-12-22"), dataplatform.RunAnswer{Outcome: dataplatform.OutcomeDone, Said: "stored"})
	platform.answers(dataplatform.ReadPlanPath("morning", "2026-12-23"), http.StatusBadGateway)
	platform.answers(dataplatform.LookAtCalendarPath("playoffs"), dataplatform.LookAnswer{Did: "nothing yet"})
	platform.answers(dataplatform.KeepNightPricesPath(), dataplatform.NightPricesKept{Kept: 4})
	platform.answers(dataplatform.ReadTimersPath(), dataplatform.Timers{Timers: []dataplatform.Timer{}})
	for _, source := range ingress.Sources {
		platform.answers(dataplatform.LookAtSourcePath(source), dataplatform.LookAnswer{Did: "nothing due"})
	}
	platform.answers(dataplatform.LookAtUnreadNewsPath(), http.StatusServiceUnavailable)
	platform.answers(dataplatform.LookAtLeaguePath("3"), dataplatform.LookAnswer{Did: "nothing has changed"})
	others.answers(backend.AnswerLateScratchPath(), backend.ScratchAnswer{Outcome: backend.ScratchOutcomeAnswered})
	others.answers(backend.LookAtTeamPath("7"), backend.TeamAnswer{Did: "nothing due"})
	others.answers(backend.TakeFactsPath(), backend.FactsAnswer{Did: "2 teams"})
	others.answers(backend.WriteSettingsPath("11"), backend.SettingsAnswer{Outcome: backend.SettingsOutcomeSaved})
	others.answers("/v1/rerun", bare(`{"new_prices":true}`))
	others.answers(backend.DecideLanesPath("7"), backend.LaneAnswer{Outcome: backend.LaneOutcomeLooked})
	others.answers(backend.RunCheckinPath("31"), backend.CheckinAnswer{Outcome: backend.CheckinOutcomeDone})
	others.answers(backend.RunAsksPath("7"), backend.AskAnswer{Outcome: backend.AskOutcomeLooked})
	others.answers(backend.RedactOldQuestionsPath(), backend.RetentionAnswer{Redacted: 1, DueAt: time.Now()})
	others.answers(metrics.RunJobPath(cleanUpJob), bare(`{"did":"2 days gone","due_at":"2026-12-28T10:00:00Z"}`))
	others.answers(metrics.RunJobPath(warningsJob), bare(`{"did":"no time for the next"}`))
	others.answers(metrics.ReadTimersPath(), metricsTimers())
	others.answers(backend.StoreAskPath("7"), backend.AskAnswer{Outcome: backend.AskOutcomeStored})

	_, _ = services.DataPlatform.RunPlanned(ctx, "night", "2026-12-22", dataplatform.RunPipeline{Pipeline: "team_stats"})
	_, _ = services.DataPlatform.ReadPlan(ctx, "morning", "2026-12-23")
	_, _ = services.DataPlatform.LookAtCalendar(ctx, "playoffs", look)
	_, _ = services.DataPlatform.KeepNightPrices(ctx)
	_, _ = services.DataPlatform.ReadTimers(ctx)
	if ran, err := services.Features.Rerun(ctx); err != nil || !ran.NewPrices {
		t.Fatalf("rerun = %+v, %v", ran, err)
	}
	_, _ = services.Backend.AttemptPickup(ctx, "41")
	_, _ = services.Backend.DecideLanes(ctx, "7")
	_, _ = services.Backend.RunAsks(ctx, "7")
	_, _ = services.Backend.RedactOldQuestions(ctx)
	if done, err := services.Metrics.RunJob(ctx, cleanUpJob); err != nil || done.Did != "2 days gone" {
		t.Fatalf("the clean-up = %+v, %v", done, err)
	}
	if done, err := services.Metrics.RunJob(ctx, warningsJob); err == nil {
		t.Fatalf("an answer without a next time was taken: %+v", done)
	}
	_, _ = services.Metrics.ReadTimers(ctx)
	_, _ = services.Backend.StoreAsk(ctx, "7", backend.ScheduleAsk{})
	for _, source := range ingress.Sources {
		if _, err := services.DataPlatform.LookAtSource(ctx, source, look); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = services.DataPlatform.LookAtUnreadNews(ctx, look)
	if _, err := services.DataPlatform.LookAtLeague(ctx, "3", look); err != nil {
		t.Fatal(err)
	}
	_, _ = services.Backend.AnswerLateScratch(ctx, backend.ScratchedPlayer{})
	_, _ = services.Backend.LookAtTeam(ctx, "7", backend.LookAtTeam{})
	if took, err := services.Backend.TakeFacts(ctx, "r-30", backend.CameIn{}); err != nil || took.Did != "2 teams" {
		t.Fatalf("what came in = %+v, %v", took, err)
	}
	if ran, err := services.Backend.RunCheckin(ctx, "31", "r-31", backend.RunCheckin{}); err != nil || ran.Outcome != backend.CheckinOutcomeDone {
		t.Fatalf("the check-in = %+v, %v", ran, err)
	}
	if _, err := services.Backend.WriteSettings(ctx, "11", backend.TakeSettings{}); err != nil {
		t.Fatal(err)
	}

	want := []string{"availability ok", "came-in ok", "daily-rankings failed: answered 502", "dime-asks ok", "dime-checkins ok", "engine-rerun ok",
		"late-scratch ok", "metrics-clean-up ok", "metrics-morning failed: unreadable answer", "news ok", "news-claims failed: answered 503",
		"night-prices ok", "player-profiles ok", "playoffs ok", "post-game ok", "question-retention ok", "schedule-sync ok",
		"scheduled-pickups ok", "stream-lanes ok", "team-looks ok"}
	if got := runs(); !slices.Equal(got, want) {
		t.Fatalf("measured %q\nwant %q", got, want)
	}
}

// A command that the backend doesn't take alerts only past a deploy's length, and the try that gets there ends the alert.
func TestACommandThatCantBeStoredIsMeasuredOnceItIsLate(t *testing.T) {
	b := NewBackend("http://backend", "tok", reporter.New(zerolog.Nop()))
	runs := measuredRuns(t)
	now, down := time.Now(), errors.New("no answer")
	for _, since := range []time.Duration{0, 30 * time.Second, 2 * time.Minute, 3 * time.Minute} {
		b.tried(pickupsJob, now.Add(-since), now, down)
	}
	b.tried(pickupsJob, now.Add(-4*time.Minute), now, nil)
	b.tried(pickupsJob, now, now, nil) // one stored at once is no run
	if got, want := runs(), []string{"scheduled-pickups failed: no answer", "scheduled-pickups failed: no answer", "scheduled-pickups ok"}; !slices.Equal(got, want) {
		t.Fatalf("measured %q, want %q", got, want)
	}
}

// The id in the point is the one that the other side logs.
func TestARunIsKnownByItsRequest(t *testing.T) {
	var sent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { sent = r.Header.Get("X-Correlation-ID") }))
	defer srv.Close()
	points, stop := measure.Recording()
	defer stop()
	_, _ = NewDataPlatform(srv.URL, "tok", reporter.New(zerolog.Nop())).KeepNightPrices(t.Context())
	if got := points(); len(got) != 1 || sent == "" || string(got[0].Detail) != `{"request":"`+sent+`"}` {
		t.Fatalf("sent %q, measured %+v", sent, got)
	}
}

// A check-in is one run however often the backend is asked: three calls in a row that fail are
// an alert, and a backend that takes some seconds to come back fails more than that.
func TestACheckinIsMeasuredOnceWithHowItEnded(t *testing.T) {
	platform := newFakeBackend("tok")
	srv := httptest.NewServer(platform)
	defer srv.Close()
	services := Connect(Config{BackendURL: srv.URL, Token: "tok", DataPlatformURL: srv.URL, FeaturesURL: srv.URL, FeaturesToken: "tok"}, zerolog.Nop())
	runs := measuredRuns(t)
	path := backend.RunCheckinPath("31")
	platform.answers(path, http.StatusBadGateway, http.StatusNotFound, cutOff(`{"data":`), backend.CheckinAnswer{Outcome: backend.CheckinOutcomeDone},
		http.StatusUnprocessableEntity)
	run := func() error {
		_, err := services.Backend.RunCheckin(t.Context(), "31", "r-31", backend.RunCheckin{})
		return err
	}
	for _, missed := range []string{"down", "a build from before the route", "cut off"} {
		if err := run(); err == nil || restate.IsTerminalError(err) {
			t.Fatalf("%s = %v, want an error that is tried again", missed, err)
		}
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if got, want := runs(), []string{"dime-checkins ok"}; !slices.Equal(got, want) {
		t.Fatalf("measured %q, want %q", got, want)
	}

	refused := run()
	if !restate.IsTerminalError(refused) {
		t.Fatalf("a refusal = %v", refused)
	}
	services.Backend.CheckinGivenUp("r-31", time.Now(), refused)
	services.Backend.CheckinGivenUp("r-31", time.Now(), restate.TerminalErrorf("asked for 20 minutes: 502"))
	if got, want := runs(), []string{"dime-checkins failed: answered 422", "dime-checkins failed: no answer", "dime-checkins ok"}; !slices.Equal(got, want) {
		t.Fatalf("measured %q, want %q", got, want)
	}
}

// An answer that can't be read is a run that failed: tried again by the flow, and
// measured as one, or a job that never gets an answer would look well.
func TestAnAnswerThatCantBeReadIsAFailedRun(t *testing.T) {
	platform := newFakeBackend("tok")
	srv := httptest.NewServer(platform)
	defer srv.Close()
	services := Connect(Config{BackendURL: srv.URL, Token: "tok", DataPlatformURL: srv.URL, FeaturesURL: srv.URL, FeaturesToken: "tok"}, zerolog.Nop())
	runs := measuredRuns(t)
	platform.answers(dataplatform.ReadPlanPath("backfill", "2026-12-22"), nil) // {"data": null}
	platform.answers(dataplatform.ReadPlanPath("morning", "2026-12-23"), bare("<html>"))
	platform.answers("/v1/rerun", cutOff(`{"new_prices":`))

	if _, err := services.DataPlatform.ReadPlan(t.Context(), "backfill", "2026-12-22"); err == nil || restate.IsTerminalError(err) {
		t.Fatalf("no data = %v", err)
	}
	if _, err := services.DataPlatform.ReadPlan(t.Context(), "morning", "2026-12-23"); err == nil || restate.IsTerminalError(err) {
		t.Fatalf("not json = %v", err)
	}
	if _, err := services.Features.Rerun(t.Context()); err == nil || restate.IsTerminalError(err) {
		t.Fatalf("an answer cut off = %v", err)
	}
	want := []string{"daily-rankings failed: unreadable answer", "engine-rerun failed: no answer", "post-game failed: unreadable answer"}
	if got := runs(); !slices.Equal(got, want) {
		t.Fatalf("measured %q, want %q", got, want)
	}
}

// LastRead follows a source that was read: the clock's beat is behind it. A read that failed,
// and work that no beat asked for, are measured and no more.
func TestASourceThatWasReadIsTheLastRead(t *testing.T) {
	platform := newFakeBackend("tok")
	srv := httptest.NewServer(platform)
	defer srv.Close()
	cfg := Config{BackendURL: srv.URL, Token: "tok", DataPlatformURL: srv.URL, FeaturesURL: srv.URL, FeaturesToken: "tok"}
	platform.answers(dataplatform.LookAtCalendarPath("playoffs"), dataplatform.LookAnswer{Did: "nothing yet"})
	news, availability := dataplatform.LookAtSourcePath(ingress.SourceNews), dataplatform.LookAtSourcePath(ingress.SourceAvailability)
	platform.answers(news, http.StatusBadGateway)
	platform.answers(availability, dataplatform.LookAnswer{Did: "nothing due"})

	services := Connect(cfg, zerolog.Nop())
	_, _ = services.DataPlatform.LookAtCalendar(t.Context(), "playoffs", dataplatform.Look{})
	_, _ = services.DataPlatform.LookAtSource(t.Context(), ingress.SourceNews, dataplatform.Look{})
	if at := services.LastRead(); !at.IsZero() {
		t.Fatalf("LastRead = %s, want never", at)
	}
	_, _ = services.DataPlatform.LookAtSource(t.Context(), ingress.SourceAvailability, dataplatform.Look{})
	if services.LastRead().IsZero() {
		t.Fatal("LastRead = never, want just now")
	}
}

// measuredRuns is how each run from now on goes, in the order of their jobs.
func measuredRuns(t *testing.T) func() []string {
	points, stop := measure.Recording()
	t.Cleanup(stop)
	return func() (went []string) {
		for _, p := range points() {
			run := *p.Subject + " " + string(p.Outcome)
			if p.Why != nil {
				run += ": " + *p.Why
			}
			went = append(went, run)
		}
		slices.Sort(went)
		return went
	}
}

// The engine's answer isn't in the services' envelope, and only a new state is new prices.
func TestARerunsAnswer(t *testing.T) {
	engine := newFakeBackend("features")
	srv := httptest.NewServer(engine)
	defer srv.Close()
	f := NewFeatures(srv.URL, "features", nil)
	for said, prices := range map[string]bool{`{"new_prices":true,"refreshed":{"outcome":"morning"}}`: true,
		`{"new_prices":false,"refreshed":{"outcome":"unchanged"}}`: false, `{"new_prices":false,"skipped":"engine off","events":0}`: false} {
		engine.answers("/v1/rerun", bare(said))
		if ran, err := f.Rerun(context.Background()); err != nil || ran.NewPrices != prices || ran.Said != said {
			t.Fatalf("%s = %+v, %v", said, ran, err)
		}
	}
	engine.answers("/v1/rerun", http.StatusServiceUnavailable)
	if _, err := f.Rerun(context.Background()); err == nil {
		t.Fatal("an engine that can't read its tables is not a run")
	}
}

func TestTheNextLookIsFurtherOutEachTimeInARow(t *testing.T) {
	var usual Retry
	for missed, want := range map[int]time.Duration{0: 30 * time.Second, 1: time.Minute, 3: 4 * time.Minute, 4: 5 * time.Minute, 1000: 5 * time.Minute} {
		if got := usual.after(missed); got != want {
			t.Errorf("after %d missed: %s, want %s", missed, got, want)
		}
	}
	if got := (Timers{}).timer().retry.after(9); got != 5*time.Minute {
		t.Errorf("the timers' list is asked for again after %s at most", got)
	}
}

func TestARefusalIsTerminalAndAnOutageIsRetried(t *testing.T) {
	status := http.StatusUnauthorized
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message":"nope"}`, status)
	}))
	defer srv.Close()
	b := NewBackend(srv.URL, "wrong", nil)

	_, err := b.AttemptPickup(context.Background(), "41")
	if !restate.IsTerminalError(err) || restate.AsTerminalError(err).Code() != 401 {
		t.Fatalf("401 = %v (terminal %v)", err, restate.IsTerminalError(err))
	}
	for _, status = range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusTooManyRequests} {
		if _, err := b.AttemptPickup(context.Background(), "41"); err == nil || restate.IsTerminalError(err) {
			t.Fatalf("%d should be retried: %v", status, err)
		}
	}
}

func TestAnUnreadableAnswerIsRetried(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":null}`))
	}))
	defer srv.Close()
	if _, err := NewBackend(srv.URL, "t", nil).AttemptPickup(context.Background(), "41"); err == nil || restate.IsTerminalError(err) {
		t.Fatalf("got %v", err)
	}
}
