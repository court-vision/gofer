package flows

// A league end to end (e2e_test.go starts Restate and serves it).

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"

	"gofer/internal/ingress"
)

// pagesTold is what the live wire would have been handed, in this run of the test.
var pagesTold *told

type told struct {
	mu       sync.Mutex
	versions map[dataplatform.LeagueID][]int
}

func (l *told) tell(at dataplatform.LeagueAt) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.versions == nil {
		l.versions = map[dataplatform.LeagueID][]int{}
	}
	l.versions[at.LeagueID] = append(l.versions[at.LeagueID], at.Version)
}

func (l *told) of(league dataplatform.LeagueID) []int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.versions[league])
}

func leagueEndToEnd(t *testing.T, platform *fakeBackend) {
	key := newID()
	path := dataplatform.LookAtLeaguePath(key)
	state := func() map[string]string { return stateOf(t, backend.LeagueObject, key) }
	looks := func() []dataplatform.Look { return bodies[dataplatform.Look](t, platform, path) }
	open := func(until time.Time) backend.Told {
		return callOn[backend.Told](t, backend.LeagueObject, key, backend.LeagueOpenCommand, backend.OpenLeague{Until: until}, "")
	}

	// A word that was long in coming: one look, and the next is a while off
	platform.answers(path, dataplatform.LookAnswer{Did: "version 1", DueAt: soon(time.Hour), Mark: text("m1"), League: &dataplatform.LeagueAt{LeagueID: 4, Version: 1}})
	open(time.Now().Add(-time.Second))
	waitUntil(t, "timed for an hour from now", func() bool { s := state(); return s["mark"] == `"m1"` && dueIn(s) > 50*time.Minute })
	if got := looks(); len(got) != 1 || got[0].Mark != nil {
		t.Fatalf("looked with %+v", got)
	}

	// Somebody opens it: a look now, and as soon again as the data platform says
	until := time.Now().UTC().Add(time.Minute).Truncate(time.Millisecond)
	platform.answers(path, dataplatform.LookAnswer{Did: "nothing has changed", DueAt: soon(time.Second)}, http.StatusBadGateway,
		dataplatform.LookAnswer{Did: "version 2", DueAt: soon(2 * time.Second), Mark: text("m2"), League: &dataplatform.LeagueAt{LeagueID: 4, Version: 2}},
		dataplatform.LookAnswer{Did: "nothing has changed", DueAt: soon(time.Hour)})
	if told := open(until); told.DueAt == nil || time.Since(*told.DueAt) > 10*time.Second {
		t.Fatalf("told = %+v", told)
	}
	// Said again while it holds: it holds longer, and sets off no look of its own. An earlier time changes nothing
	longer := until.Add(time.Minute)
	for _, again := range []time.Time{longer, until} {
		if told := open(again); told.DueAt != nil {
			t.Fatalf("a word said again set off a look: %+v", told)
		}
	}
	waitUntil(t, "three looks and the retry of one", func() bool { return len(looks()) == 4 && dueIn(state()) > 50*time.Minute })
	got := looks()
	if !got[0].OpenUntil.Equal(until) || *got[0].Mark != "m1" || !got[3].OpenUntil.Equal(longer) || *got[3].Mark != "m2" {
		t.Fatalf("looked with %+v", got)
	}
	time.Sleep(time.Second)
	if n := len(looks()); n != 4 {
		t.Fatalf("%d looks", n)
	}
	// Whoever tells the pages heard of each answer that named a version, once: a replay tells nobody again
	if got := pagesTold.of(4); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("told of %v", got)
	}

	// A look an operator cancels leaves the league stopped. The next word times it again, though the last still holds
	key = newID()
	path = dataplatform.LookAtLeaguePath(key)
	hang, answer := held(t)
	platform.answers(path, dataplatform.LookAnswer{Did: "version 1", DueAt: soon(5 * time.Second)}, after{hang, http.StatusServiceUnavailable})
	open(until)
	var next string
	waitUntil(t, "the next look timed", func() bool { s := state(); next = strings.Trim(s["timer"], `"`); return dueIn(s) > time.Second })
	waitUntil(t, "it running", func() bool { return len(looks()) == 2 })
	cancelInvocation(t, next)
	time.Sleep(time.Second) // the cancel reaches the look before its call answers
	answer()
	waitUntil(t, "the league stopped", func() bool { return state()["stopped"] == "true" })

	// One there is nothing left to ask about holds nothing
	platform.answers(path, dataplatform.LookAnswer{Did: "no league of ours this season"})
	if told := open(longer); told.DueAt == nil {
		t.Fatal("a stopped league wasn't timed again")
	}
	waitUntil(t, "nothing held", func() bool { return len(looks()) == 1 && len(state()) == 0 })

	// A page that waits is answered by a look of its own, now, in place of the one held. It is the word that
	// the league is open as well, and the mark goes on
	key = newID()
	path = dataplatform.LookAtLeaguePath(key)
	refresh := func(asked, until time.Time) backend.Told {
		return callOn[backend.Told](t, backend.LeagueObject, key, backend.LeagueRefreshCommand,
			backend.RefreshLeague{AskedAt: asked, Until: until}, "")
	}
	platform.answers(path, dataplatform.LookAnswer{Did: "version 1", DueAt: soon(time.Hour), Mark: text("m1")},
		dataplatform.LookAnswer{Did: "version 2; the periods ahead are next", DueAt: soon(0)},
		dataplatform.LookAnswer{Did: "nothing has changed", DueAt: soon(time.Hour), Mark: text("m2")}, http.StatusBadGateway)
	open(time.Now().Add(-time.Second))
	waitUntil(t, "timed for an hour from now", func() bool { return dueIn(state()) > 50*time.Minute })
	asked := time.Now().UTC().Truncate(time.Millisecond)
	if told := refresh(asked, longer); told.DueAt == nil || len(looks()) < 2 {
		t.Fatalf("told = %+v after %d looks", told, len(looks()))
	}
	waitUntil(t, "the look it left, and an hour's wait", func() bool { s := state(); return s["mark"] == `"m2"` && dueIn(s) > 50*time.Minute })
	got = looks()
	if len(got) != 3 || !got[1].AskedAt.Equal(asked) || !got[1].OpenUntil.Equal(longer) || *got[1].Mark != "m1" ||
		got[2].AskedAt != nil || !got[2].OpenUntil.Equal(longer) || *got[2].Mark != "m1" {
		t.Fatalf("looked with %+v", got)
	}
	// One that isn't answered is an answer all the same: the page reads for itself, and the look is timed again
	if told := refresh(time.Now(), until); told.DueAt != nil {
		t.Fatalf("told = %+v", told)
	}
	// (what is held says when in whole seconds, so a retry a second away can read as due already)
	waitUntil(t, "timed again after the miss", func() bool {
		s := state()
		return s["missed"] != "" && s["mark"] == `"m2"` && s["timer"] != "" && dueIn(s) < time.Minute
	})
	// One an operator cancels stops the league, as a cancelled fire does: it had taken the place of the look
	// held, so nothing still fires. The next page's look starts it again
	hang, answer = held(t)
	platform.answers(path, after{hang, http.StatusServiceUnavailable}, dataplatform.LookAnswer{Did: "nothing has changed", DueAt: soon(time.Hour)})
	ended := make(chan int, 1)
	raw, _ := json.Marshal(backend.RefreshLeague{AskedAt: time.Now().UTC(), Until: until})
	go func() {
		status, _ := sendTo(t, backend.LeagueObject, key, backend.LeagueRefreshCommand, raw, "",
			ingress.SignCommand(testToken, backend.LeagueObject, key, backend.LeagueRefreshCommand, raw))
		ended <- status
	}()
	waitUntil(t, "a look for the page, with none held", func() bool { return len(looks()) == 1 && state()["timer"] == "" })
	cancelInvocation(t, underWay(t, backend.LeagueObject, key, backend.LeagueRefreshCommand))
	time.Sleep(time.Second)
	answer()
	if status := <-ended; status != http.StatusConflict {
		t.Fatalf("a cancelled refresh answered %d", status)
	}
	waitUntil(t, "the league stopped", func() bool { s := state(); return s["stopped"] == "true" && s["timer"] == "" })
	if told := refresh(time.Now(), until); told.DueAt == nil {
		t.Fatal("a stopped league wasn't looked at")
	}
	waitUntil(t, "it going again", func() bool { s := state(); return s["stopped"] == "" && dueIn(s) > 50*time.Minute })

	raw, _ = json.Marshal(backend.OpenLeague{Until: until})
	for _, command := range backend.LeagueCommands {
		if status, out := sendTo(t, backend.LeagueObject, key, command, raw, "", ""); status != http.StatusUnauthorized {
			t.Fatalf("unsigned %s: %d %s", command, status, out)
		}
	}
}
