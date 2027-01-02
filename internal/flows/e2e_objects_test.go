package flows

// The Lane, Ask and Timers objects end to end (e2e_test.go starts Restate and
// serves them). The backend's answers are scripted per route: what each object
// does follows from what a step says is due.

import (
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gofer/internal/ingress"

	measure "github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/backend"
	"github.com/rs/zerolog"
)

func soon(in time.Duration) *time.Time {
	at := time.Now().UTC().Add(in)
	return &at
}

func laneAnswer(outcome backend.LaneOutcome, due *time.Time, timed []backend.PickupTimer, dropped ...backend.PickupID) backend.LaneAnswer {
	return backend.LaneAnswer{Outcome: outcome, Lane: json.RawMessage(`{"id":1,"value":40.50}`), DueAt: due, Timed: timed, Dropped: dropped}
}

func startCmd(team backend.TeamID) backend.StartLane {
	return backend.StartLane{LaneID: 1, UserID: 11, TeamID: team, HolderPlayerID: 4594268, HolderName: "Anthony Edwards",
		StartPeriod: 64, StartDate: "2026-12-23", EndPeriod: 70, EndDate: "2026-12-29", FirstDecisionAt: time.Now().UTC(),
		Notify: backend.LaneNotifyEmail, Projection: json.RawMessage(`{"gain":4.0}`), Others: []backend.LanePlan{},
		GoodUntil: time.Now().UTC().Add(13 * time.Second)}
}

// laneCmd is startCmd for a lane that is taken (TakeLane).
func laneCmd(id backend.LaneID) backend.TakeLane {
	return backend.TakeLane{LaneID: id, UserID: 11, HolderPlayerID: 4594268, HolderName: "Anthony Edwards",
		StartPeriod: 64, StartDate: "2026-12-23", EndPeriod: 70, EndDate: "2026-12-29", FirstDecisionAt: time.Now().UTC(),
		Notify: backend.LaneNotifyEmail, Projection: json.RawMessage(`{"gain":4.0}`), Others: []backend.LanePlan{}}
}

// dueIn is how far off the time in an object's state is (0: it has none).
func dueIn(state map[string]string) time.Duration {
	at, err := time.Parse(`"`+time.RFC3339+`"`, state["due_at"])
	if err != nil || state["timer"] == "" {
		return 0
	}
	return time.Until(at)
}

func teamID() (string, backend.TeamID) {
	key := newID()
	id, _ := strconv.Atoi(key)
	return key, backend.TeamID(id)
}

func laneEndToEnd(t *testing.T, fake *fakeBackend) {
	state := func(key string) map[string]string { return stateOf(t, backend.LaneObject, key) }

	t.Run("started, decided at its time, its pickup timed and made", func(t *testing.T) {
		key, team := teamID()
		pickup := newID()
		number, _ := strconv.Atoi(pickup)
		pickupDue := time.Now().Add(3 * time.Second)
		// The decision's step stored the pickup: the Pickup object hears of it from the lane's flow.
		fake.store(pickup, int(team), pickupDue)
		timed := []backend.PickupTimer{{PickupID: backend.PickupID(number), DueAt: pickupDue}}
		fake.answers(backend.StartLanePath(key), laneAnswer(backend.LaneOutcomeStored, soon(time.Second), nil))
		fake.answers(backend.DecideLanesPath(key), laneAnswer(backend.LaneOutcomeLooked, soon(time.Hour), timed))

		got := callOn[backend.LaneAnswer](t, backend.LaneObject, key, backend.LaneStartCommand, startCmd(team), "lane-"+key)
		if got.Outcome != backend.LaneOutcomeStored || string(got.Lane) != `{"id":1,"value":40.50}` {
			t.Fatalf("start = %+v (the lane passed on as it came: %s)", got, got.Lane)
		}
		waitUntil(t, "the decision made", func() bool { return len(fake.askedOf(backend.DecideLanesPath(key))) == 1 })
		waitUntil(t, "the pickup made at its time", func() bool { return fake.status(pickup) == "executed" })
		if got := fake.callsFor(pickup); !reflect.DeepEqual(got, []string{"attempt"}) {
			t.Fatalf("the pickup's calls = %v", got)
		}
		waitUntil(t, "the next decision timed", func() bool { return state(key)["timer"] != "" })
		if at, _ := time.Parse(`"`+time.RFC3339+`"`, state(key)["due_at"]); time.Until(at) < 50*time.Minute {
			t.Fatalf("due_at = %s", state(key)["due_at"])
		}
	})

	t.Run("a pause lets go of its pickup's timer and of the lane's", func(t *testing.T) {
		key, team := teamID()
		pickup := newID()
		number, _ := strconv.Atoi(pickup)
		fake.store(pickup, int(team), time.Now().Add(time.Hour))
		fake.answers(backend.StartLanePath(key), laneAnswer(backend.LaneOutcomeStored, soon(time.Hour),
			[]backend.PickupTimer{{PickupID: backend.PickupID(number), DueAt: *soon(time.Hour)}}))
		fake.answers(backend.ChangeLanePath(key), laneAnswer(backend.LaneOutcomeChanged, nil, nil, backend.PickupID(number)))
		callOn[backend.LaneAnswer](t, backend.LaneObject, key, backend.LaneStartCommand, startCmd(team), "")
		waitUntil(t, "both timers held", func() bool { return state(key)["timer"] != "" && hasTimer(t, pickup) })
		paused := backend.LaneStatusPaused
		got := callOn[backend.LaneAnswer](t, backend.LaneObject, key, backend.LaneChangeCommand,
			backend.ChangeLane{LaneID: 1, TeamID: team, Status: &paused, GoodUntil: *soon(13 * time.Second)}, "")
		if got.Outcome != backend.LaneOutcomeChanged {
			t.Fatalf("change = %+v", got)
		}
		waitUntil(t, "both objects cleared", func() bool { return len(state(key)) == 0 && len(objectState(t, pickup)) == 0 })
	})

	t.Run("taken: stored whatever the backend answers first, then decided at its time", func(t *testing.T) {
		key, _ := teamID()
		fake.answers(backend.WriteLanePath(key), http.StatusServiceUnavailable, http.StatusUnauthorized, http.StatusUnprocessableEntity,
			laneAnswer(backend.LaneOutcomeStored, soon(3*time.Second), nil))
		fake.answers(backend.DecideLanesPath(key), laneAnswer(backend.LaneOutcomeLooked, nil, nil))
		taken, _ := handOverTo(t, backend.LaneObject, key, backend.LaneTakeCommand, laneCmd(1), "4594268-0")
		if _, ended := endOf[backend.LaneAnswer](t, taken, 300*time.Millisecond); ended {
			t.Fatal("it ended before the backend took it")
		}
		got, _ := endOf[backend.LaneAnswer](t, taken, 10*time.Second)
		if got.Outcome != backend.LaneOutcomeStored || string(got.Lane) != `{"id":1,"value":40.50}` {
			t.Fatalf("take = %+v", got)
		}
		waitUntil(t, "the decision made", func() bool { return len(fake.askedOf(backend.DecideLanesPath(key))) == 1 })
		waitUntil(t, "the object cleared", func() bool { return len(state(key)) == 0 })
		if got := fake.askedOf(backend.WriteLanePath(key)); len(got) != 4 {
			t.Fatalf("the write was sent %d times", len(got))
		}
	})

	t.Run("the same spot from a second client is known at once, and the lane that is refused leaves the team's timer", func(t *testing.T) {
		key, _ := teamID()
		fake.answers(backend.WriteLanePath(key), http.StatusServiceUnavailable, laneAnswer(backend.LaneOutcomeStored, soon(time.Hour), nil),
			laneAnswer(backend.LaneOutcomeLimit, soon(time.Hour), nil))
		handOverTo(t, backend.LaneObject, key, backend.LaneTakeCommand, laneCmd(1), "4594268-0")
		if _, status := handOverTo(t, backend.LaneObject, key, backend.LaneTakeCommand, laneCmd(2), "4594268-0"); status != "PreviouslyAccepted" {
			t.Fatalf("the same spot again: %s", status)
		}
		taken, _ := handOverTo(t, backend.LaneObject, key, backend.LaneTakeCommand, laneCmd(3), "6450-0")
		if got, _ := endOf[backend.LaneAnswer](t, taken, 10*time.Second); got.Outcome != backend.LaneOutcomeLimit {
			t.Fatalf("one too many = %+v", got)
		}
		if at := dueIn(state(key)); at < 50*time.Minute {
			t.Fatalf("due in %s", at)
		}
	})

	t.Run("a stop sent before the lane is stored comes after it, and before its first decision", func(t *testing.T) {
		key, _ := teamID()
		stopped := backend.LaneStatusEnded
		fake.answers(backend.WriteLanePath(key), http.StatusServiceUnavailable, http.StatusServiceUnavailable, laneAnswer(backend.LaneOutcomeStored, soon(0), nil))
		fake.answers(backend.UpdateLanePath(key), http.StatusServiceUnavailable, laneAnswer(backend.LaneOutcomeChanged, nil, nil))
		fake.answers(backend.DecideLanesPath(key), laneAnswer(backend.LaneOutcomeLooked, nil, nil))
		handOverTo(t, backend.LaneObject, key, backend.LaneTakeCommand, laneCmd(1), "4594268-0")
		taken, _ := handOverTo(t, backend.LaneObject, key, backend.LaneUpdateCommand, backend.UpdateLane{LaneID: 1, Status: &stopped}, "")
		if got, _ := endOf[backend.LaneAnswer](t, taken, 10*time.Second); got.Outcome != backend.LaneOutcomeChanged {
			t.Fatalf("stop = %+v", got)
		}
		waitUntil(t, "the object cleared", func() bool { return len(state(key)) == 0 })
		time.Sleep(time.Second)
		if got := fake.askedOf(backend.DecideLanesPath(key)); len(got) != 0 {
			t.Fatalf("a lane that was stopped was decided %d times", len(got))
		}
	})

	t.Run("a start the backend never answered is looked at again", func(t *testing.T) {
		key, team := teamID()
		fake.answers(backend.StartLanePath(key), http.StatusUnprocessableEntity) // terminal: not tried twice
		fake.answers(backend.DecideLanesPath(key), http.StatusBadGateway, laneAnswer(backend.LaneOutcomeLooked, nil, nil))
		raw, _ := json.Marshal(startCmd(team))
		status, out := sendTo(t, backend.LaneObject, key, backend.LaneStartCommand, raw, "",
			ingress.SignCommand(testToken, backend.LaneObject, key, backend.LaneStartCommand, raw))
		if status == http.StatusOK {
			t.Fatalf("start = %d %s", status, out)
		}
		// Whether the step got in isn't known, so the object looks: once refused, then answered
		waitUntil(t, "two looks", func() bool { return len(fake.askedOf(backend.DecideLanesPath(key))) == 2 })
		waitUntil(t, "the object cleared", func() bool { return len(state(key)) == 0 })
		if got := fake.askedOf(backend.StartLanePath(key)); len(got) != 1 {
			t.Fatalf("the refused start was sent %d times", len(got))
		}
	})

	t.Run("a signature for another object is refused", func(t *testing.T) {
		key, team := teamID()
		raw, _ := json.Marshal(startCmd(team))
		status, _ := sendTo(t, backend.LaneObject, key, backend.LaneStartCommand, raw, "",
			ingress.SignCommand(testToken, backend.AskObject, key, backend.LaneStartCommand, raw))
		if status == http.StatusOK {
			t.Fatal("accepted")
		}
	})
}

func askEndToEnd(t *testing.T, fake *fakeBackend) {
	t.Run("taken, and called off while it isn't stored yet", func(t *testing.T) { askTakenAndCalledOff(t, fake) })
	key, team := teamID()
	answer := func(outcome backend.AskOutcome, due *time.Time) backend.AskAnswer {
		return backend.AskAnswer{Outcome: outcome, DueAt: due}
	}
	state := func() map[string]string { return stateOf(t, backend.AskObject, key) }

	// Stored, due in a second; the look finds a check-in running, so it waits an hour for its end
	fake.answers(backend.StoreAskPath(key), http.StatusBadGateway, answer(backend.AskOutcomeStored, soon(2*time.Second)))
	fake.answers(backend.RunAsksPath(key), answer(backend.AskOutcomeLooked, soon(time.Hour)), answer(backend.AskOutcomeLooked, nil))
	cmd := backend.ScheduleAsk{AskID: 5, UserID: 11, TeamID: team, ConversationID: 7, What: "Start Wemby if he plays",
		DueAt: *soon(2 * time.Second), GoodUntil: *soon(13 * time.Second)}
	got := callOn[backend.AskAnswer](t, backend.AskObject, key, backend.AskScheduleCommand, cmd, "ask-"+key)
	if got.Outcome != backend.AskOutcomeStored || len(fake.askedOf(backend.StoreAskPath(key))) != 2 {
		t.Fatalf("schedule = %+v after %d tries", got, len(fake.askedOf(backend.StoreAskPath(key))))
	}
	waitUntil(t, "the look at its time", func() bool { return len(fake.askedOf(backend.RunAsksPath(key))) == 1 })
	waitUntil(t, "the wait for the check-in", func() bool { return state()["timer"] != "" })

	// The check-in ends: the backend says look, one way
	raw, _ := json.Marshal(backend.Look{Why: "check-in 3 ended"})
	status, out := sendTo(t, backend.AskObject, key, backend.AskLookCommand+"/send", raw, "look-3",
		ingress.SignCommand(testToken, backend.AskObject, key, backend.AskLookCommand, raw))
	if status >= 300 {
		t.Fatalf("look = %d %s", status, out)
	}
	waitUntil(t, "the second look", func() bool { return len(fake.askedOf(backend.RunAsksPath(key))) == 2 })
	waitUntil(t, "the object cleared", func() bool { return len(state()) == 0 })

	fake.answers(backend.CancelAskPath(key), answer(backend.AskOutcomeCancelled, soon(time.Hour)))
	if got := callOn[backend.AskAnswer](t, backend.AskObject, key, backend.AskCancelCommand, backend.CancelAsk{AskID: 6}, ""); got.Outcome != backend.AskOutcomeCancelled {
		t.Fatalf("cancel = %+v", got)
	}
	waitUntil(t, "the asks left timed", func() bool { return state()["timer"] != "" })
}

// An ask that is due the moment it is stored, and called off before that: both are brought to their end, in the order they
// were sent, and the ask never runs. One that isn't called off does.
func askTakenAndCalledOff(t *testing.T, fake *fakeBackend) {
	key, _ := teamID()
	state := func() map[string]string { return stateOf(t, backend.AskObject, key) }
	ask := func(id backend.AskID) backend.TakeAsk {
		return backend.TakeAsk{AskID: id, UserID: 11, ConversationID: 7, What: "Start Wemby if he plays", DueAt: *soon(0), Move: json.RawMessage(`{"kind":"lineup"}`)}
	}
	fake.answers(backend.WriteAskPath(key), http.StatusServiceUnavailable, http.StatusNotFound, http.StatusServiceUnavailable,
		backend.AskAnswer{Outcome: backend.AskOutcomeStored, DueAt: soon(0)})
	fake.answers(backend.CancelAskPath(key), http.StatusBadGateway, backend.AskAnswer{Outcome: backend.AskOutcomeCancelled})
	fake.answers(backend.RunAsksPath(key), backend.AskAnswer{Outcome: backend.AskOutcomeLooked})
	handOverTo(t, backend.AskObject, key, backend.AskTakeCommand, ask(5), "ask-5")
	taken, _ := handOverTo(t, backend.AskObject, key, backend.AskCallOffCommand, backend.CancelAsk{AskID: 5}, "")
	if got, _ := endOf[backend.AskAnswer](t, taken, 10*time.Second); got.Outcome != backend.AskOutcomeCancelled {
		t.Fatalf("call off = %+v", got)
	}
	waitUntil(t, "the object cleared", func() bool { return len(state()) == 0 })
	time.Sleep(time.Second)
	if got := fake.askedOf(backend.RunAsksPath(key)); len(got) != 0 {
		t.Fatalf("an ask that was called off ran %d times", len(got))
	}
	writes := fake.askedOf(backend.WriteAskPath(key))
	if len(writes) != 4 || !strings.Contains(writes[3], `"move":{"kind":"lineup"}`) {
		t.Fatalf("written as %q", writes)
	}

	handOverTo(t, backend.AskObject, key, backend.AskTakeCommand, ask(6), "ask-6")
	waitUntil(t, "the look at its time", func() bool { return len(fake.askedOf(backend.RunAsksPath(key))) == 1 })
	waitUntil(t, "the object cleared", func() bool { return len(state()) == 0 })
}

func checkinEndToEnd(t *testing.T, fake *fakeBackend) {
	points, stop := measure.Recording() // the other objects' runs too, which go on beside it
	defer stop()
	key, _ := teamID()
	path := backend.RunCheckinPath(key)
	budget := backend.SpendID(9)
	cmd := backend.RunCheckin{ReservationID: &budget}
	raw, _ := json.Marshal(cmd)

	// The backend dies in the middle of it, isn't back yet at the next call, answers from a build that doesn't know
	// the route, and then runs it to its end
	fake.answers(path, cutOff(`{"data":`), http.StatusBadGateway, http.StatusNotFound, backend.CheckinAnswer{Outcome: backend.CheckinOutcomeDone})
	got := callOn[backend.CheckinAnswer](t, backend.CheckinObject, key, backend.CheckinRunCommand, cmd, "checkin-"+key)
	if got.Outcome != backend.CheckinOutcomeDone {
		t.Fatalf("run = %+v", got)
	}
	asked := fake.askedOf(path)
	if len(asked) != 4 || asked[0] != asked[3] || !strings.Contains(asked[3], `"reservation_id":9`) {
		t.Fatalf("the backend was asked %q", asked)
	}
	if as := fake.requests(path); as[0] == "" || len(slices.Compact(as)) != 1 {
		t.Fatalf("the calls of one check-in came as the requests %q, want one", as)
	}

	// The same command again, as the backend sends it when it doesn't know whether the first arrived
	status, out := sendTo(t, backend.CheckinObject, key, backend.CheckinRunCommand+"/send", raw, "checkin-"+key,
		ingress.SignCommand(testToken, backend.CheckinObject, key, backend.CheckinRunCommand, raw))
	if status >= 300 {
		t.Fatalf("sent again = %d %s", status, out)
	}
	if status, _ := sendTo(t, backend.CheckinObject, key, backend.CheckinRunCommand, raw, "", "not signed"); status != http.StatusUnauthorized {
		t.Fatalf("without a signature = %d", status)
	}
	if n := len(fake.askedOf(path)); n != 4 {
		t.Fatalf("the backend was asked %d times", n)
	}

	// What the backend refuses isn't asked again
	refused, _ := teamID()
	fake.answers(backend.RunCheckinPath(refused), http.StatusUnprocessableEntity)
	status, _ = sendTo(t, backend.CheckinObject, refused, backend.CheckinRunCommand, raw, "",
		ingress.SignCommand(testToken, backend.CheckinObject, refused, backend.CheckinRunCommand, raw))
	if n := len(fake.askedOf(backend.RunCheckinPath(refused))); status != http.StatusUnprocessableEntity || n != 1 {
		t.Fatalf("a refusal = %d after %d calls", status, n)
	}

	// Only the refused one is a run that failed: the other was run to its end, and no flow but its own is answered 404
	var said string
	failed := func(why string) (n int) {
		for _, p := range points() {
			if *p.Subject == "dime-checkins" && p.Why != nil && *p.Why == why {
				said = string(p.Detail)
				n++
			}
		}
		return n
	}
	waitUntil(t, "the refusal measured", func() bool { return failed("answered 422") == 1 })
	if want := `{"request":"` + fake.requests(backend.RunCheckinPath(refused))[0] + `"}`; said != want {
		t.Fatalf("the refused run says %s, want %s", said, want)
	}
	if n := failed("answered 404"); n != 0 {
		t.Fatalf("%d failed runs measured of a check-in that was run to its end", n)
	}
}

func timersEndToEnd(t *testing.T, fake *fakeBackend) {
	key, _ := teamID()
	due, held, sooner := newID(), newID(), newID()
	const team = 60
	fake.store(due, team, time.Now().Add(-time.Second))
	fake.store(held, team, time.Now().Add(2*time.Hour))
	fake.store(sooner, team, time.Now().Add(2*time.Hour))
	call(t, held, "schedule", scheduleCmd(1, 2*time.Hour), "")
	call(t, sooner, "schedule", scheduleCmd(1, 2*time.Hour), "")
	waitUntil(t, "two timers held", func() bool { return hasTimer(t, held) && hasTimer(t, sooner) })
	before, moved := objectState(t, held)["timer"], objectState(t, sooner)["timer"]

	timer := func(object backend.TimedObject, key string, in time.Duration) backend.Timer {
		return backend.Timer{Object: object, Key: key, DueAt: *soon(in)}
	}
	fake.answers(backend.DecideLanesPath(key), laneAnswer(backend.LaneOutcomeLooked, nil, nil))
	list := backend.Timers{Timers: []backend.Timer{
		timer(backend.TimedObjectPickup, due, -time.Minute), // stored without a flow, and overdue
		timer(backend.TimedObjectPickup, held, 3*time.Hour), // held already, and sooner
		timer(backend.TimedObjectPickup, sooner, time.Hour), // held, but the row says sooner now
		timer(backend.TimedObjectLane, key, time.Second),    // a lane nothing holds
		timer(backend.TimedObjectCalendar, retentionJob, 0), // the backend's own job of the calendar
	}}
	fake.answers(backend.RedactOldQuestionsPath(), http.StatusInternalServerError,
		backend.RetentionAnswer{Redacted: 3, DueAt: *soon(24 * time.Hour)})
	// The first time the backend is still the old build (404)
	fake.answers(backend.ReadTimersPath(), http.StatusNotFound, list, backend.Timers{Timers: []backend.Timer{}})
	if !AskToRestore(t.Context(), ingress.New(ingressAt, testToken), []string{rowsKey}, zerolog.Nop()) {
		t.Fatal("restore was refused")
	}
	waitUntil(t, "the overdue pickup made", func() bool { return fake.status(due) == "executed" })
	waitUntil(t, "the lane decided", func() bool { return len(fake.askedOf(backend.DecideLanesPath(key))) == 1 })
	waitUntil(t, "the moved pickup timed again", func() bool { return objectState(t, sooner)["timer"] != moved })
	if at, _ := time.Parse(`"`+time.RFC3339+`"`, objectState(t, sooner)["due_at"]); time.Until(at) > 61*time.Minute {
		t.Fatalf("due_at = %s", objectState(t, sooner)["due_at"])
	}
	if got := objectState(t, held)["timer"]; got != before {
		t.Fatalf("a timer that was right was set again: %s, was %s", got, before)
	}
	waitUntil(t, "the list read twice, and let go", func() bool {
		return len(fake.askedOf(backend.ReadTimersPath())) == 3 && len(stateOf(t, TimersObject, rowsKey)) == 0
	})
	for _, id := range []string{held, sooner} {
		call(t, id, "cancel", backend.CancelPickup{TeamID: team}, "")
	}
	// The sweep that failed was tried again, and the next is tomorrow's
	sweep := func() map[string]string { return stateOf(t, backend.CalendarObject, retentionJob) }
	waitUntil(t, "the sweep made and timed again", func() bool {
		return len(fake.askedOf(backend.RedactOldQuestionsPath())) == 2 && dueIn(sweep()) > 23*time.Hour
	})
}
