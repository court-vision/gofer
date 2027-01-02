package flows

// The game nights end to end (e2e_test.go starts Restate and serves them): Night,
// Calendar and Engine, against a scripted data platform and engine. What the clock sends goes through the clock's own client (internal/ingress).
//
// There is one engine object, so what counts its runs goes one after another.

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"gofer/internal/ingress"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/rs/zerolog"
)

const (
	rerunPath = "/v1/rerun"
	newPrices = bare(`{"new_prices":true}`)
	unmoved   = bare(`{"new_prices":false}`)
)

func gameNightsEndToEnd(t *testing.T, platform, engine *fakeBackend, plans *fakePlans) {
	clock := ingress.New(ingressAt, testToken)
	send := func(object, key, handler string, body any) {
		t.Helper()
		if err := clock.Send(t.Context(), ingress.Message{Object: object, Key: key, Handler: handler, Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	say := func(night string, state dataplatform.NightState) {
		t.Helper()
		state.Night = night
		send(dataplatform.NightObject, night, dataplatform.NightStateCommand, state)
	}
	pokeIt := func(why string) {
		send(dataplatform.EngineObject, ingress.EngineKey, dataplatform.EnginePokeCommand, dataplatform.Poke{Why: why})
	}
	runs := func() int { return len(engine.askedOf(rerunPath)) }
	kept := func() int { return len(platform.askedOf(dataplatform.KeepNightPricesPath())) }
	engineState := func() map[string]string { return stateOf(t, dataplatform.EngineObject, ingress.EngineKey) }
	now := func() *time.Time { return soon(0) }

	t.Run("two close pokes are one run, tried again while the engine is down", func(t *testing.T) {
		engine.answers(rerunPath, http.StatusServiceUnavailable, http.StatusBadGateway, newPrices, unmoved)
		platform.answers(dataplatform.KeepNightPricesPath(), http.StatusServiceUnavailable, dataplatform.NightPricesKept{Kept: 2})
		pokeIt("verdict.changed")
		// The second by anybody, unsigned: it answers the time the first one set
		raw, _ := json.Marshal(dataplatform.Poke{Why: "by hand"})
		status, out := sendTo(t, dataplatform.EngineObject, ingress.EngineKey, dataplatform.EnginePokeCommand, raw, "", "")
		var taken dataplatform.Taken
		if err := json.Unmarshal(out, &taken); status != http.StatusOK || err != nil || taken.DueAt == nil || time.Until(*taken.DueAt) > 3*time.Second {
			t.Fatalf("poke = %d %s", status, out)
		}
		waitUntil(t, "a missed run timed again", func() bool { return engineState()["missed"] != "" })
		waitUntil(t, "the night's prices kept", func() bool { return kept() == 2 })
		waitUntil(t, "the object cleared", func() bool { return len(engineState()) == 0 })
		if runs() != 3 {
			t.Fatalf("%d calls, want one run's three tries", runs())
		}
		// A run that moved nothing has no prices to keep
		pokeIt("note.changed")
		waitUntil(t, "the next run", func() bool { return runs() == 4 })
		waitUntil(t, "the object cleared", func() bool { return len(engineState()) == 0 })
		if kept() != 2 {
			t.Fatalf("prices kept %d times", kept())
		}
	})

	t.Run("an engine run an operator cancels is marked stopped", func(t *testing.T) {
		until, answer := held(t)
		engine.answers(rerunPath, newPrices, unmoved)
		platform.answers(dataplatform.KeepNightPricesPath(), after{until, http.StatusServiceUnavailable})
		pokeIt("verdict.changed")
		var timer string
		waitUntil(t, "a run timed", func() bool { timer = strings.Trim(engineState()["timer"], `"`); return timer != "" })
		waitUntil(t, "the prices being kept", func() bool { return kept() == 1 })
		cancelInvocation(t, timer)
		time.Sleep(time.Second) // the cancel reaches the run before its call answers
		answer()
		waitUntil(t, "the run marked stopped", func() bool { return engineState()["stopped"] == "true" })
		pokeIt("by hand")
		waitUntil(t, "the next poke's run", func() bool { return runs() == 2 && len(engineState()) == 0 })
	})

	t.Run("there is one engine to poke", func(t *testing.T) {
		raw, _ := json.Marshal(dataplatform.Poke{Why: "by hand"})
		if status, out := sendTo(t, dataplatform.EngineObject, "wnba", dataplatform.EnginePokeCommand, raw, "", ""); status < 400 {
			t.Fatalf("poke = %d %s", status, out)
		}
	})

	t.Run("a night from its first box score to its plan", func(t *testing.T) {
		night := "2026-11-22"
		plan := nightPlan + "/" + night
		state := func() map[string]string { return stateOf(t, dataplatform.NightObject, night) }
		plans.has(plan, time.Minute, []dataplatform.PlanStep{{Pipeline: "player_game_stats"}}, map[string][]any{
			"player_game_stats": {dataplatform.RunAnswer{Outcome: dataplatform.OutcomeDone, Said: "stored", Reprice: true}}})
		engine.answers(rerunPath, newPrices)
		resting := soon(time.Hour)
		platform.answers(dataplatform.KeepNightPricesPath(), dataplatform.NightPricesKept{RestUntil: resting})

		// Two games end close together: one run, and the night waits for the others
		first, second := time.Now().UTC().Add(-time.Second), time.Now().UTC()
		say(night, dataplatform.NightState{LinesAt: &first})
		say(night, dataplatform.NightState{LinesAt: &second})
		waitUntil(t, "the engine run for them", func() bool { return runs() == 1 })
		waitUntil(t, "the rest kept", func() bool { s := engineState(); return s["rest_until"] != "" && len(s) == 1 })
		if s := state(); plans.readsOf(plan) != 0 || len(s) != 1 || s["lines_at"] == "" {
			t.Fatalf("a night still on: its plan was read %d times, and it holds %v", plans.readsOf(plan), s)
		}

		say(night, dataplatform.NightState{LinesAt: &second, Final: true})
		waitUntil(t, "the plan seen through", func() bool { return stateOf(t, PlanObject, plan)["closed"] == "true" })
		waitUntil(t, "the engine run on the game logs", func() bool { return runs() == 2 })
		if kept() != 1 {
			t.Fatalf("the night's prices were asked for %d times, though there were none to keep before %s", kept(), resting)
		}

		// The clock starts again and says the same, then a late box score is corrected
		over := state()
		if len(over) != 2 || over["final"] != "true" || over["lines_at"] == "" {
			t.Fatalf("a night that is over holds %v", over)
		}
		say(night, dataplatform.NightState{LinesAt: &second, Final: true})
		say(night, dataplatform.NightState{Final: true})
		say(night, dataplatform.NightState{})
		time.Sleep(3 * time.Second) // past a poke's run
		if got := state(); runs() != 2 || !reflect.DeepEqual(got, over) {
			t.Fatalf("a state sent again: %d runs, %v", runs(), got)
		}
		third := time.Now().UTC()
		say(night, dataplatform.NightState{LinesAt: &third, Final: true})
		waitUntil(t, "the engine run for the correction", func() bool { return runs() == 3 })
		if n := plans.readsOf(plan); n != 1 || len(plans.of(plan)) != 1 {
			t.Fatalf("the plan was read %d times and ran %v", n, plans.of(plan))
		}
	})

	t.Run("a night's state has to be signed", func(t *testing.T) {
		night := "2026-12-21"
		raw, _ := json.Marshal(dataplatform.NightState{Night: night, Final: true})
		for _, signature := range []string{"", ingress.SignCommand(testToken, dataplatform.NightObject, "2026-12-20", dataplatform.NightStateCommand, raw)} {
			if status, out := sendTo(t, dataplatform.NightObject, night, dataplatform.NightStateCommand, raw, "", signature); status != http.StatusUnauthorized {
				t.Fatalf("signature %q: %d %s", signature, status, out)
			}
		}
		if s := stateOf(t, dataplatform.NightObject, night); len(s) != 0 {
			t.Fatalf("state left: %v", s)
		}
	})

	t.Run("the timers are read back from the data platform, and the calendar goes round", func(t *testing.T) {
		quality, night, morning := dataplatform.LookAtCalendarPath("data-quality"), "night/2026-11-24", "morning/2026-11-25"
		platform.answers(quality, dataplatform.LookAnswer{Did: "45 checks", DueAt: soon(24 * time.Hour)})
		platform.answers(dataplatform.LookAtCalendarPath("playoffs"), dataplatform.LookAnswer{Did: "the games of the night", DueAt: soon(23 * time.Hour),
			Reprice: true, Timed: []dataplatform.Timer{
				{Object: "Season", Key: "2027", DueAt: *now()}, // one this build doesn't have
				{Object: dataplatform.TimedObjectPlan, Key: morning, DueAt: *soon(2 * time.Hour)}}})
		platform.answers(dataplatform.ReadTimersPath(), http.StatusNotFound, dataplatform.Timers{Timers: []dataplatform.Timer{
			{Object: dataplatform.TimedObjectCalendar, Key: "data-quality", DueAt: *soon(-time.Hour)},
			{Object: dataplatform.TimedObjectCalendar, Key: "playoffs", DueAt: *now()},
			{Object: dataplatform.TimedObjectPlan, Key: night, DueAt: *soon(time.Hour)},
		}}, dataplatform.Timers{Timers: []dataplatform.Timer{}})
		before := runs()
		if !AskToRestore(t.Context(), clock, []string{gameNightsKey}, zerolog.Nop()) {
			t.Fatal("restore was refused")
		}
		waitUntil(t, "the day's jobs run and timed again", func() bool {
			return dueIn(stateOf(t, backend.CalendarObject, "data-quality")) > 23*time.Hour && dueIn(stateOf(t, backend.CalendarObject, "playoffs")) > 22*time.Hour
		})
		waitUntil(t, "the night timed", func() bool { return dueIn(stateOf(t, PlanObject, night)) > 50*time.Minute })
		waitUntil(t, "the morning after timed", func() bool { return dueIn(stateOf(t, PlanObject, morning)) > 110*time.Minute })
		waitUntil(t, "the engine run", func() bool { return runs() == before+1 })
		waitUntil(t, "the list read twice, and let go", func() bool {
			return len(platform.askedOf(dataplatform.ReadTimersPath())) == 3 && len(stateOf(t, TimersObject, gameNightsKey)) == 0
		})
		if n := len(platform.askedOf(quality)); n != 1 {
			t.Fatalf("the check ran %d times", n)
		}
	})
}
