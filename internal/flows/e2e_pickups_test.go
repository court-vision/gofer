package flows

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"testing"
	"time"

	"gofer/internal/ingress"

	"github.com/court-vision/typestry/go/backend"
)

func pickupID(id string) backend.PickupID {
	n, _ := strconv.Atoi(id)
	return backend.PickupID(n)
}

// takeCmd is a pickup for the team, due in a while.
func takeCmd(id, team string, in time.Duration) backend.TakePickup {
	n, _ := strconv.Atoi(team)
	return backend.TakePickup{PickupID: pickupID(id), Pickup: scheduleCmd(backend.TeamID(n), in)}
}

// handOver sends a team's command to Pickups (handOverTo).
func handOver(t *testing.T, team, handler string, body any, key string) (string, string) {
	t.Helper()
	return handOverTo(t, backend.PickupsObject, team, handler, body, key)
}

// handOverTo sends a team's command the way the backend does, without waiting for it to run: what Restate
// calls the invocation, and whether it took it now or had it already.
func handOverTo(t *testing.T, object, team, handler string, body any, key string) (string, string) {
	t.Helper()
	raw, _ := json.Marshal(body)
	status, out := sendTo(t, object, team, handler+"/send", raw, key, ingress.SignCommand(testToken, object, team, handler, raw))
	var taken struct {
		InvocationID string `json:"invocationId"`
		Status       string `json:"status"`
	}
	if err := json.Unmarshal(out, &taken); err != nil || status != http.StatusAccepted {
		t.Fatalf("%s: %d %s", handler, status, out)
	}
	return taken.InvocationID, taken.Status
}

// cameTo waits a while for what a command of Pickups answers (endOf).
func cameTo(t *testing.T, invocation string, wait time.Duration) (backend.PickupAnswer, bool) {
	t.Helper()
	return endOf[backend.PickupAnswer](t, invocation, wait)
}

// endOf waits a while for what an invocation answers, as the backend does; false when it hasn't ended.
func endOf[A any](t *testing.T, invocation string, wait time.Duration) (A, bool) {
	t.Helper()
	var a A
	resp, err := (&http.Client{Timeout: wait}).Get(ingressAt + "/restate/attach/" + invocation)
	if err != nil {
		return a, false
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return a, false
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &a) != nil {
		t.Fatalf("attach: %d %s", resp.StatusCode, raw)
	}
	return a, true
}

func pickupsEndToEnd(t *testing.T, fake *fakeBackend) {
	t.Run("stored at once, then made at its time by its own object", func(t *testing.T) {
		id, team := newID(), newID()
		fake.script(id, "defer:1", "settle:executed")
		taken, _ := handOver(t, team, backend.PickupsTakeCommand, takeCmd(id, team, 2*time.Second), "wemby-0")
		a, ended := cameTo(t, taken, 5*time.Second)
		if !ended || a.Outcome != backend.PickupOutcomeStored || rowOf(a).Status != "pending" {
			t.Fatalf("take = %+v, %v", a, ended)
		}
		waitUntil(t, "a timer held", func() bool { return hasTimer(t, id) })
		waitUntil(t, "the pickup made", func() bool { return fake.status(id) == "executed" })
		if got := fake.callsFor(id); !reflect.DeepEqual(got, []string{"write", "attempt", "attempt"}) {
			t.Fatalf("due once, deferred once, made: %v", got)
		}
		waitUntil(t, "the object cleared", func() bool { return len(objectState(t, id)) == 0 })
	})

	t.Run("the same player from a second client is known at once, and another player isn't", func(t *testing.T) {
		first, second, team := newID(), newID(), newID()
		fake.script("write "+first, "refuse:503", "refuse:503", "refuse:503", "refuse:503")
		handOver(t, team, backend.PickupsTakeCommand, takeCmd(first, team, time.Minute), "wemby-0")
		if _, status := handOver(t, team, backend.PickupsTakeCommand, takeCmd(second, team, time.Minute), "wemby-0"); status != "PreviouslyAccepted" {
			t.Fatalf("the same player again: %s", status)
		}
		another := newID()
		if _, status := handOver(t, another, backend.PickupsTakeCommand, takeCmd(newID(), another, time.Minute), "wemby-0"); status != "Accepted" {
			t.Fatalf("the same player on another team: %s", status)
		}
		waitUntil(t, "the first one stored", func() bool { return fake.status(first) == "pending" })
		if got := fake.callsFor(second); len(got) != 0 {
			t.Fatalf("the second one reached the backend: %v", got)
		}
	})

	t.Run("a write is tried until the backend takes it, a refused call too", func(t *testing.T) {
		id, team := newID(), newID()
		fake.script("write "+id, "refuse:503", "refuse:401", "refuse:404", "refuse:503")
		taken, _ := handOver(t, team, backend.PickupsTakeCommand, takeCmd(id, team, time.Second), "wemby-0")
		if _, ended := cameTo(t, taken, 500*time.Millisecond); ended {
			t.Fatal("it ended before the backend took it")
		}
		waitUntil(t, "the pickup made", func() bool { return fake.status(id) == "executed" })
	})

	t.Run("called off: the row, then its timer", func(t *testing.T) {
		id, team := newID(), newID()
		handOver(t, team, backend.PickupsTakeCommand, takeCmd(id, team, 3*time.Second), "wemby-0")
		waitUntil(t, "a timer held", func() bool { return hasTimer(t, id) })
		for range 2 { // and once more, which finds it as it left it
			taken, _ := handOver(t, team, backend.PickupsCancelCommand, backend.CallOffPickup{PickupID: pickupID(id)}, "")
			if a, _ := cameTo(t, taken, 5*time.Second); a.Outcome != backend.PickupOutcomeCancelled {
				t.Fatalf("cancel = %+v", a)
			}
		}
		waitUntil(t, "the object cleared", func() bool { return len(objectState(t, id)) == 0 })
		time.Sleep(4 * time.Second) // past its time: nothing fires
		if got := fake.callsFor(id); !reflect.DeepEqual(got, []string{"write", "cancel", "cancel"}) {
			t.Fatalf("calls = %v", got)
		}
	})

	t.Run("one that is refused when it is stored isn't timed", func(t *testing.T) {
		first, second, team := newID(), newID(), newID()
		handOver(t, team, backend.PickupsTakeCommand, takeCmd(first, team, time.Minute), "wemby-0")
		taken, _ := handOver(t, team, backend.PickupsTakeCommand, takeCmd(second, team, time.Minute), "wemby-1")
		a, _ := cameTo(t, taken, 5*time.Second)
		if a.Outcome != backend.PickupOutcomeDuplicate || a.Error == nil || rowOf(a).Status != "failed" {
			t.Fatalf("take = %+v", a)
		}
		if s := objectState(t, second); len(s) != 0 {
			t.Fatalf("state left: %v", s)
		}
	})

	t.Run("another team's pickup can't be called off", func(t *testing.T) {
		id, team := newID(), newID()
		handOver(t, team, backend.PickupsTakeCommand, takeCmd(id, team, time.Minute), "wemby-0")
		waitUntil(t, "it stored", func() bool { return fake.status(id) == "pending" })
		taken, _ := handOver(t, newID(), backend.PickupsCancelCommand, backend.CallOffPickup{PickupID: pickupID(id)}, "")
		if a, _ := cameTo(t, taken, 5*time.Second); a.Outcome != backend.PickupOutcomeNotFound || fake.status(id) != "pending" {
			t.Fatalf("cancel = %+v, the row %s", a, fake.status(id))
		}
	})

	t.Run("a command the backend didn't sign is refused", func(t *testing.T) {
		id, team := newID(), newID()
		raw, _ := json.Marshal(takeCmd(id, team, time.Minute))
		for _, signature := range []string{"", ingress.SignCommand(testToken, backend.PickupsObject, team+"1", "take", raw)} {
			if status, out := sendTo(t, backend.PickupsObject, team, "take", raw, "", signature); status != http.StatusUnauthorized {
				t.Fatalf("signature %q: %d %s", signature, status, out)
			}
		}
		if got := fake.callsFor(id); len(got) != 0 {
			t.Fatalf("an unsigned command reached the backend: %v", got)
		}
	})
}
