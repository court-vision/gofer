package flows

// The plans end to end (e2e_test.go starts Restate and serves them): Plan, Pipeline and Queue against a data
// platform that has pipelines named after what goes wrong with them. It runs after the other objects, since it
// reads what is measured, which is the whole process's.

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gofer/internal/ingress"

	measure "github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
)

// fakePlans is a data platform's two routes for plans: each pipeline has a script of its own.
type fakePlans struct {
	mu      sync.Mutex
	plans   map[string][]any // by the plan's key: what each read is answered (the last from then on)
	reads   map[string]int
	scripts map[string][]any // by "<key>/<pipeline>": what each run is answered: a RunAnswer, an HTTP code or a slow answer
	ran     []ranAt          // in the order the runs began
	going   map[string]int   // runs under way, by the plan's name
	crowded bool             // two were, at one time
}

type ranAt struct {
	what string // "<key>/<pipeline>"
	mark string
	at   time.Time
}

func (f *fakePlans) next(of map[string][]any, key string) any {
	said := of[key]
	if len(said) == 0 {
		return dataplatform.RunAnswer{Outcome: dataplatform.OutcomeDone, Said: "stored"}
	}
	if len(said) > 1 {
		of[key] = said[1:]
	}
	return said[0]
}

func (f *fakePlans) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	parts := strings.Split(strings.TrimPrefix(req.URL.Path, "/v1/internal/flows/plans/"), "/") // night 2026-12-28 run
	if len(parts) != 3 || req.Header.Get("Authorization") != "Bearer "+testToken {
		http.Error(w, "no such route", http.StatusNotFound)
		return
	}
	name, key := parts[0], parts[0]+"/"+parts[1]
	raw, _ := io.ReadAll(req.Body)
	f.mu.Lock()
	var answer any
	if parts[2] == "read" {
		f.reads[key]++
		answer = f.next(f.plans, key)
	} else {
		var ask dataplatform.RunPipeline
		_ = json.Unmarshal(raw, &ask)
		mark := ""
		if ask.Mark != nil {
			mark = *ask.Mark
		}
		f.ran = append(f.ran, ranAt{key + "/" + ask.Pipeline, mark, time.Now()})
		answer = f.next(f.scripts, key+"/"+ask.Pipeline)
		f.going[name]++
		f.crowded = f.crowded || f.going[name] > 1
		defer func() { f.mu.Lock(); f.going[name]--; f.mu.Unlock() }()
	}
	f.mu.Unlock()
	if late, ok := answer.(after); ok {
		<-late.until
		answer = late.said
	}
	if code, refused := answer.(int); refused {
		http.Error(w, "refused", code)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "message": "", "data": answer})
}

// of is the pipelines run for a plan, in order.
func (f *fakePlans) of(key string) (names []string) {
	for _, run := range f.runs(key) {
		names = append(names, strings.TrimPrefix(run.what, key+"/"))
	}
	return names
}

func (f *fakePlans) runs(key string) (all []ranAt) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, run := range f.ran {
		if strings.HasPrefix(run.what, key+"/") {
			all = append(all, run)
		}
	}
	return all
}

func (f *fakePlans) readsOf(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads[key]
}

// has scripts a plan and the runs of its pipelines.
func (f *fakePlans) has(key string, closes time.Duration, steps []dataplatform.PlanStep, runs map[string][]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.plans[key] = []any{dataplatform.PlanAnswer{Said: "every game is final", Plan: &dataplatform.Plan{Steps: steps, ClosesAt: *soon(closes)}}}
	for pipeline, said := range runs {
		f.scripts[key+"/"+pipeline] = said
	}
}

func newFakePlans() *fakePlans {
	return &fakePlans{plans: map[string][]any{}, reads: map[string]int{}, scripts: map[string][]any{}, going: map[string]int{}}
}

// quickWaits are a plan's waits in the tests.
var quickWaits = Waits{Again: 1500 * time.Millisecond, Busy: 500 * time.Millisecond,
	Lost: Retry{First: 500 * time.Millisecond, Max: time.Second}}

func plansEndToEnd(t *testing.T, platform *fakePlans, fake *fakeBackend, restart func(down time.Duration)) {
	points, stop := measure.Recording()
	defer stop()
	closed := func(plan, date string) (said []string) {
		for _, p := range points() {
			if p.Metric == "plan.closed" && *p.Subject == plan && p.Labels["date"] == date {
				why := string(p.Outcome)
				if p.Why != nil {
					why += ": " + *p.Why
				}
				said = append(said, why)
			}
		}
		return said
	}
	give := func(key string, in time.Duration) {
		t.Helper()
		// As a flow does. The handler is private, so the test's own object passes it on
		raw, _ := json.Marshal(dataplatform.Timer{Object: dataplatform.TimedObjectPlan, Key: key, DueAt: *soon(in)})
		if status, out := sendTo(t, "Giver", "test", "give", raw, "", ""); status >= 300 {
			t.Fatalf("give: %d %s", status, out)
		}
	}
	state := func(key string) map[string]string { return stateOf(t, PlanObject, key) }
	isClosed := func(key string) func() bool { return func() bool { return state(key)["closed"] == "true" } }
	came := func(key string) map[string]dataplatform.Outcome {
		var all map[string]Ended
		_ = json.Unmarshal([]byte(state(key)["pipelines"]), &all)
		outcomes := map[string]dataplatform.Outcome{}
		for name, ended := range all {
			outcomes[name] = ended.Outcome
		}
		return outcomes
	}
	step := func(name string, after ...string) dataplatform.PlanStep {
		return dataplatform.PlanStep{Pipeline: name, After: after}
	}
	run := func(outcome dataplatform.Outcome, until *time.Time) dataplatform.RunAnswer {
		return dataplatform.RunAnswer{Outcome: outcome, Said: string(outcome), Until: until}
	}
	const done, notReady, failed, busy = dataplatform.OutcomeDone, dataplatform.OutcomeNotReady, dataplatform.OutcomeFailed, dataplatform.OutcomeBusy

	t.Run("a night from its games to closed, whatever goes wrong on the way", func(t *testing.T) {
		night, morning, mark := "night/2026-12-22", "morning/2026-12-23", "2026-12-22 abc"
		log, late := step("log"), step("late")
		log.Mark, late.NotBefore = &mark, soon(4*time.Second)
		stored := run(done, nil)
		stored.Timed = []dataplatform.Timer{{Object: dataplatform.TimedObjectPlan, Key: morning, DueAt: *soon(0)}}
		stored.CameIn = &dataplatform.CameIn{ScheduleMoved: true} // the game log brought a game that the schedule hadn't
		fake.answers(backend.TakeFactsPath(), backend.FactsAnswer{Did: "no team's"})
		partly := soon(7 * time.Second)
		platform.has(night, 20*time.Second, []dataplatform.PlanStep{log, step("other"), step("lines", "log"), late, step("ledger", "lines", "late")},
			map[string][]any{
				"log":   {run(failed, nil), stored},
				"other": {run(busy, nil), http.StatusBadGateway, http.StatusBadGateway, run(done, nil)},
				"late":  {run(notReady, soon(5*time.Second)), run(done, partly), run(notReady, nil), run(done, nil)},
			})
		platform.has(morning, 20*time.Second, []dataplatform.PlanStep{step("boards")}, nil)
		whole := platform.plans[night][0]
		platform.plans[night] = []any{http.StatusBadGateway, dataplatform.PlanAnswer{Said: "the games can't be over yet", Until: soon(time.Hour)}, whole}

		give(night, 0)
		waitUntil(t, "the night timed for when its games should be over", func() bool { return dueIn(state(night)) > 50*time.Minute })
		give(night, 0) // live stats has every game final
		waitUntil(t, "the first runs", func() bool { return len(platform.of(night)) >= 2 })
		give(night, 0) // and says so again: it waits its turn
		waitUntil(t, "the ledger, which comes after what was stored in part", func() bool { return slices.Contains(platform.of(night), "ledger") })
		if time.Now().After(*partly) {
			t.Fatalf("it waited for the rest: %v", platform.of(night))
		}
		waitUntil(t, "the night closed", isClosed(night))

		counts, order := map[string]int{}, platform.of(night)
		for _, name := range order {
			counts[name]++
		}
		if want := map[string]int{"log": 2, "other": 4, "lines": 1, "late": 4, "ledger": 1}; !reflect.DeepEqual(counts, want) {
			t.Fatalf("ran %v, want %v", counts, want)
		}
		again := slices.Index(order, "log") + 1 + slices.Index(order[slices.Index(order, "log")+1:], "log")
		if slices.Index(order, "lines") < again || order[len(order)-1] != "late" {
			t.Fatalf("the order was %v", order)
		}
		for _, one := range platform.runs(night) {
			if one.mark != "" != strings.HasSuffix(one.what, "/log") {
				t.Fatalf("%s was sent the mark %q", one.what, one.mark)
			}
			if strings.HasSuffix(one.what, "/late") && one.at.Before(*late.NotBefore) {
				t.Fatalf("late ran %s early", late.NotBefore.Sub(one.at))
			}
		}
		if platform.crowded {
			t.Fatal("two pipelines of one kind of plan ran at one time")
		}
		if got := came(night); len(got) != 5 || slices.ContainsFunc(slices.Collect(maps.Values(got)), func(o dataplatform.Outcome) bool { return o != done }) {
			t.Fatalf("they came to %v", got)
		}
		waitUntil(t, "the morning it timed closed", isClosed(morning))
		waitUntil(t, "the backend told of the moved game", func() bool { return len(fake.askedOf(backend.TakeFactsPath())) > 0 })
		if got := fake.askedOf(backend.TakeFactsPath()); !slices.Equal(got, []string{`{"verdicts":[],"news":[],"schedule_moved":true}`}) {
			t.Fatalf("told %v", got)
		}
		if got := append(closed("night", "2026-12-22"), closed("morning", "2026-12-23")...); !reflect.DeepEqual(got, []string{"ok", "ok"}) {
			t.Fatalf("measured %v", got)
		}
		for _, name := range []string{"log", "late"} {
			if left := stateOf(t, PipelineObject, night+"/"+name); len(left) != 0 {
				t.Fatalf("%s left %v", name, left)
			}
		}

		// Told again, days later if need be: nothing is read or run
		give(night, 0)
		time.Sleep(time.Second)
		if n := platform.readsOf(night); n != 3 || len(platform.of(night)) != len(order) || state(night)["timer"] != "" {
			t.Fatalf("a closed night was read %d times: %v", n, state(night))
		}
	})

	t.Run("what never ran is named, and holds up only what comes after it", func(t *testing.T) {
		night, two, minutes := "night/2026-12-23", 2, 0
		costly := step("costly")
		costly.Tries, costly.RetryMinutes = &two, &minutes
		platform.has(night, 4*time.Second, []dataplatform.PlanStep{costly, step("after-it", "costly"), step("broken"), step("fine")},
			map[string][]any{"costly": {run(failed, nil)}, "broken": {http.StatusInternalServerError}})
		give(night, 0)
		waitUntil(t, "the night closed", isClosed(night))
		ran := platform.of(night)
		if n := len(slices.DeleteFunc(slices.Clone(ran), func(name string) bool { return name != "costly" })); n != 2 || slices.Contains(ran, "after-it") {
			t.Fatalf("ran %v", ran)
		}
		want := map[string]dataplatform.Outcome{"costly": failed, "after-it": notReady, "broken": lost, "fine": done}
		if got := came(night); !reflect.DeepEqual(got, want) {
			t.Fatalf("they came to %v", got)
		}
		if got := closed("night", "2026-12-23"); !reflect.DeepEqual(got, []string{"failed: never ran for 2026-12-23: after-it, broken, costly"}) {
			t.Fatalf("measured %v", got)
		}
	})

	t.Run("a step goes ahead without those before it, and one brings others", func(t *testing.T) {
		morning := "morning/2026-12-24"
		boards := step("boards", "projection")
		boards.WithoutThemAt = soon(3 * time.Second)
		never := step("never", "projection")
		scored := run(done, nil)
		trial := step("trial", "projection") // one that joins later may go ahead without the others too
		trial.WithoutThemAt = soon(5 * time.Second)
		scored.Then = []dataplatform.PlanStep{step("refit"), trial}
		platform.has(morning, 8*time.Second, []dataplatform.PlanStep{step("projection"), boards, never, step("scores", "boards")},
			map[string][]any{"projection": {run(notReady, nil)}, "scores": {scored}})
		give(morning, 0)
		waitUntil(t, "the refit", func() bool { return slices.Contains(platform.of(morning), "refit") })
		waitUntil(t, "the trial", func() bool { return slices.Contains(platform.of(morning), "trial") })
		for _, one := range platform.runs(morning) {
			if strings.HasSuffix(one.what, "/boards") && one.at.Before(*boards.WithoutThemAt) {
				t.Fatal("the boards didn't wait")
			}
		}
		waitUntil(t, "the morning closed", isClosed(morning))
		if got := closed("morning", "2026-12-24"); !reflect.DeepEqual(got, []string{"failed: never ran for 2026-12-24: never, projection"}) {
			t.Fatalf("measured %v", got)
		}
	})

	t.Run("a plan read after it closed is run once through", func(t *testing.T) {
		night := "night/2026-12-24"
		platform.has(night, -time.Hour, []dataplatform.PlanStep{step("first"), step("second", "first"), step("broken")}, map[string][]any{"broken": {run(failed, nil)}})
		give(night, 0)
		waitUntil(t, "the night closed", isClosed(night))
		ran := platform.of(night)
		if slices.Sort(ran); !reflect.DeepEqual(ran, []string{"broken", "first", "second"}) {
			t.Fatalf("ran %v", ran)
		}
	})

	t.Run("a night with nothing to run is forgotten", func(t *testing.T) {
		night := "night/2026-12-25"
		platform.has(night, 0, []dataplatform.PlanStep{}, nil)
		give(night, 0)
		waitUntil(t, "the plan read", func() bool { return platform.readsOf(night) == 1 })
		waitUntil(t, "the object cleared", func() bool { return len(state(night)) == 0 })
		if got := closed("night", "2026-12-25"); got != nil {
			t.Fatalf("measured %v", got)
		}
	})

	t.Run("a plan an operator cancels is marked stopped, and so are its pipelines", func(t *testing.T) {
		night := "night/2026-12-26"
		until, answer := held(t)
		platform.has(night, time.Minute, []dataplatform.PlanStep{step("slow"), step("again")},
			map[string][]any{"slow": {after{until, run(done, nil)}}, "again": {run(failed, nil)}})
		give(night, 0)
		waitUntil(t, "a run under way", func() bool { return slices.Contains(platform.of(night), "slow") })
		give(night, 0) // waits behind the plan, and would start it over the moment it is cancelled
		cancelInvocation(t, underWay(t, PlanObject, night, fireHandler))
		time.Sleep(time.Second)
		answer()
		waitUntil(t, "the plan marked stopped", func() bool { return state(night)["stopped"] == "true" && state(night)["closed"] == "true" })
		waitUntil(t, "its pipelines stopped", func() bool {
			return underWay(t, PipelineObject, night+"/slow", runHandler) == "" && underWay(t, PipelineObject, night+"/again", runHandler) == ""
		})
		ran := len(platform.of(night))
		give(night, 0) // as the lists do at each turn of the day
		time.Sleep(3 * time.Second)
		if got := platform.of(night); len(got) != ran || platform.readsOf(night) != 1 {
			t.Fatalf("read %d times, ran %v after it was cancelled", platform.readsOf(night), got)
		}
		if got := closed("night", "2026-12-26"); got != nil {
			t.Fatalf("measured %v", got)
		}
	})

	t.Run("a past night is run again as often as somebody asks", func(t *testing.T) {
		night := "backfill/2026-12-20"
		until, answer := held(t)
		platform.has(night, time.Minute, []dataplatform.PlanStep{step("log"), step("lines", "log")}, map[string][]any{"log": {after{until, run(done, nil)}, run(done, nil)}})
		raw, _ := json.Marshal(dataplatform.StartPlan{Why: "asked for by hand"})
		for _, signature := range []string{"", ingress.SignCommand(testToken, PlanObject, "backfill/2026-12-21", dataplatform.PlanStartCommand, raw)} {
			if status, out := sendTo(t, PlanObject, night, dataplatform.PlanStartCommand, raw, "", signature); status != http.StatusUnauthorized {
				t.Fatalf("signature %q: %d %s", signature, status, out)
			}
		}
		start := func() {
			t.Helper()
			if err := ingress.New(ingressAt, testToken).Send(t.Context(), ingress.Message{Object: PlanObject, Key: night,
				Handler: dataplatform.PlanStartCommand, Body: dataplatform.StartPlan{Why: "asked for by hand"}}); err != nil {
				t.Fatal(err)
			}
		}
		start()
		waitUntil(t, "a run under way", func() bool { return len(platform.of(night)) == 1 })
		start() // waits for the one that is going
		start() // and this one with it: one run answers both
		answer()
		waitUntil(t, "it run twice", func() bool { return len(platform.of(night)) == 4 })
		waitUntil(t, "it closed", isClosed(night))
		if got := platform.of(night); !reflect.DeepEqual(got, []string{"log", "lines", "log", "lines"}) || platform.readsOf(night) != 2 {
			t.Fatalf("read %d times, ran %v", platform.readsOf(night), got)
		}
		give(night, 0) // a time starts none that has closed
		time.Sleep(time.Second)
		start()
		waitUntil(t, "a closed one run once more", func() bool { return len(platform.of(night)) == 6 })
		waitUntil(t, "it closed", func() bool { return len(closed("backfill", "2026-12-20")) == 3 })
		if got := closed("backfill", "2026-12-20"); !reflect.DeepEqual(got, []string{"ok", "ok", "ok"}) || platform.readsOf(night) != 3 {
			t.Fatalf("read %d times, measured %v", platform.readsOf(night), got)
		}
	})

	t.Run("one that waits in line when the plan closes isn't run again", func(t *testing.T) {
		night := "night/2026-12-28"
		until, answer := held(t)
		slow := step("slow")
		slow.NotBefore = soon(700 * time.Millisecond) // after broken, and before its next turn
		platform.has(night, 3*time.Second, []dataplatform.PlanStep{step("broken"), slow},
			map[string][]any{"broken": {run(failed, nil)}, "slow": {after{until, run(done, nil)}}})
		give(night, 0)
		waitUntil(t, "both run", func() bool { return len(platform.of(night)) == 2 })
		time.Sleep(4 * time.Second) // broken's next turn comes, and the plan closes
		answer()
		waitUntil(t, "the night closed", isClosed(night))
		if ran := platform.of(night); len(ran) != 2 {
			t.Fatalf("ran %v", ran)
		}
		if got := came(night); !reflect.DeepEqual(got, map[string]dataplatform.Outcome{"broken": failed, "slow": done}) {
			t.Fatalf("they came to %v", got)
		}
	})

	t.Run("this service is down for a while, with a run under way", func(t *testing.T) {
		night, over := "night/2026-12-27", "morning/2026-12-27"
		until, answer := held(t)
		platform.has(night, 25*time.Second, []dataplatform.PlanStep{step("slow"), step("waits"), step("last", "slow", "waits")},
			map[string][]any{"slow": {after{until, http.StatusBadGateway}, run(busy, nil), run(done, nil)}, "waits": {run(notReady, soon(3*time.Second)), run(done, nil)}})
		partly := run(done, soon(3500*time.Millisecond))
		platform.has(over, 4*time.Second, []dataplatform.PlanStep{step("broken"), step("partly")},
			map[string][]any{"broken": {run(failed, nil)}, "partly": {partly}})
		give(night, 0)
		give(over, 0)
		waitUntil(t, "a run under way", func() bool { return slices.Contains(platform.of(night), "slow") })
		waitUntil(t, "one to run again, and one with more to come", func() bool { return len(platform.of(over)) == 2 })
		restart(5 * time.Second)
		answer()
		waitUntil(t, "the night closed", isClosed(night))
		if ran := platform.of(night); ran[len(ran)-1] != "last" || len(ran) != 6 {
			t.Fatalf("ran %v", ran)
		}
		if got := closed("night", "2026-12-27"); !reflect.DeepEqual(got, []string{"ok"}) {
			t.Fatalf("measured %v", got)
		}
		// The other closed while the service was down: nothing of it is run again
		waitUntil(t, "the morning closed", isClosed(over))
		if ran := platform.of(over); len(ran) != 2 {
			t.Fatalf("ran %v after it closed", ran)
		}
		if got := came(over); !reflect.DeepEqual(got, map[string]dataplatform.Outcome{"broken": failed, "partly": done}) {
			t.Fatalf("they came to %v", got)
		}
	})
}

// giver passes a time on as a flow does: what holds one is private to Restate.
func giver() restate.ServiceDefinition {
	return restate.NewObject("Giver").Handler("give", restate.NewObjectHandler(
		func(ctx restate.ObjectContext, due dataplatform.Timer) (restate.Void, error) {
			if !takesTime(string(due.Object)) {
				return restate.Void{}, restate.ToTerminalError(fmt.Errorf("%s takes no time", due.Object))
			}
			giveTime(ctx, string(due.Object), due.Key, due.DueAt)
			return restate.Void{}, nil
		}))
}
