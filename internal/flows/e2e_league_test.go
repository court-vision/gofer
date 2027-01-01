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

	// Somebody here makes three moves: one look, at the time the last of them says, with a later one held, with a sooner
	// one, and with the word of an earlier move coming in after it
	moved := func(at, due time.Time) {
		told := callOn[backend.Told](t, backend.LeagueObject, key, backend.LeagueMovedCommand, backend.LeagueMoved{LookAt: at}, "")
		if told.DueAt == nil || !told.DueAt.Equal(due) {
			t.Fatalf("told = %+v", told)
		}
	}
	platform.answers(path, dataplatform.LookAnswer{Did: "version 3", DueAt: soon(time.Hour), Mark: text("m3"), League: &dataplatform.LeagueAt{LeagueID: 4, Version: 3}})
	last := time.Now().Add(2 * time.Second)
	moved(last.Add(-time.Second), last.Add(-time.Second))
	moved(last, last)
	moved(last.Add(-time.Second/2), last)
	waitUntil(t, "the league looked at", func() bool { return state()["mark"] == `"m3"` && dueIn(state()) > 50*time.Minute })
	if late := time.Since(last); late < 0 || len(looks()) != 1 || !slices.Equal(pagesTold.of(4), []int{1, 2, 3}) {
		t.Fatalf("%d looks, %s after the time, and told of %v", len(looks()), late, pagesTold.of(4))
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

	for command, message := range map[string]any{
		backend.LeagueOpenCommand: backend.OpenLeague{Until: until}, backend.LeagueMovedCommand: backend.LeagueMoved{LookAt: until},
	} {
		raw, _ := json.Marshal(message)
		if status, out := sendTo(t, backend.LeagueObject, key, command, raw, "", ""); status != http.StatusUnauthorized {
			t.Fatalf("%s, unsigned: %d %s", command, status, out)
		}
	}
}
