package wire

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/rs/zerolog"
)

func at(league, version int) dataplatform.LeagueAt {
	return dataplatform.LeagueAt{LeagueID: dataplatform.LeagueID(league), Version: version}
}

// said is each frame as "<event> <data>".
func said(frames ...string) string {
	var got []string
	for _, f := range frames {
		_, event, _ := strings.Cut(f, "\nevent: ")
		event, data, _ := strings.Cut(event, "\ndata: ")
		got = append(got, event+" "+strings.TrimSpace(data))
	}
	return strings.Join(got, ", ")
}

func TestLeagueTopics(t *testing.T) {
	got := topics(t, "league:4, league:12,league:4,sheet")
	if len(got.Leagues) != 2 || !got.Leagues[4] || !got.Leagues[12] || !got.Sheet || got.String() != "sheet+league" {
		t.Fatalf("%+v", got)
	}
	for _, raw := range []string{"league", "league:", "league:0", "league:-4", "league:04", "league:Goblins", "league:1234567890"} {
		if got, err := ParseTopics(raw); err == nil {
			t.Errorf("ParseTopics(%q) = %+v, want an error", raw, got)
		}
	}
}

func TestALeaguesNewVersionGoesToThoseWhoFollowIt(t *testing.T) {
	h := NewHub(10, 10, 8)
	open := func(raw string) (*stream, string) {
		st, first, err := h.join("1.2.3.4", topics(t, raw))
		if err != nil {
			t.Fatal(err)
		}
		return st, string(first)
	}
	tell := func(league, version int, news bool, sent int) {
		t.Helper()
		if p, err := h.PublishLeague(at(league, version)); err != nil || p.News != news || p.Sent != sent {
			t.Fatalf("league %d at %d: %+v, %v", league, version, p, err)
		}
	}
	early, first := open("league:4,league:5")
	if first != "" {
		t.Fatalf("nothing is known of either league yet: %q", first)
	}
	other, _ := open("league:7")
	sheet, _ := open("sheet")

	tell(4, 12, true, 1)
	tell(4, 12, false, 0) // said again: no news
	tell(6, 3, true, 0)   // nobody follows it
	tell(4, 13, true, 1)
	if got := said(queued(early)...); got != `league {"league_id":4,"version":12}, league {"league_id":4,"version":13}` {
		t.Fatalf("got %s", got)
	}
	if queued(other) != nil || queued(sheet) != nil {
		t.Fatal("a league went to a stream that didn't ask for it")
	}

	// One that opens now is told where its leagues stand, as no news, and then what changes
	late, first := open("league:6,league:5,league:4")
	if got := strings.SplitAfter(first, "\n\n"); said(got[:len(got)-1]...) !=
		`league_held {"league_id":4,"version":13}, league_held {"league_id":6,"version":3}` {
		t.Fatalf("opened with %q", first)
	}
	tell(6, 1, true, 1) // a copy that was begun anew counts from one again
	if got := said(queued(late)...); got != `league {"league_id":6,"version":1}` {
		t.Fatalf("got %s", got)
	}
	if s := h.Status(); s.Leagues != 2 {
		t.Fatalf("status: %+v", s)
	}

	h.CloseAll()
	if _, err := h.PublishLeague(at(4, 14)); !errors.Is(err, ErrClosed) {
		t.Fatalf("a wire that is going took it: %v", err)
	}
}

func TestALeagueReachesAnOpenStreamAndOnlyOursTellOfIt(t *testing.T) {
	w := newWire(t, nil)
	send := func(auth, body string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, w.srv.URL+"/v1/league", strings.NewReader(body))
		req.Header.Set("Authorization", auth)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	_, r := w.openOn(t, "?topics=league:4", "https://www.courtvision.dev")
	if e, _ := r.next(t); e.retry != "2000" {
		t.Fatalf("retry: %+v", e)
	}
	if code, _ := send("Bearer nope", `{"league_id":4,"version":1}`); code != http.StatusUnauthorized {
		t.Fatalf("a stranger's word: %d", code)
	}
	for _, body := range []string{`{`, `{}`, `{"league_id":4}`, `{"version":1}`, `{"league_id":4,"version":0}`} {
		if code, _ := send("Bearer "+token, body); code != http.StatusBadRequest {
			t.Errorf("%s: %d", body, code)
		}
	}
	if code, answer := send("Bearer "+token, `{"league_id":4,"version":2}`); code != http.StatusOK || !strings.Contains(answer, `"sent":1`) {
		t.Fatalf("%d %s", code, answer)
	}
	if e, _ := r.next(t); e.name != "league" || e.data != `{"league_id":4,"version":2}` {
		t.Fatalf("%+v", e)
	}
	_, r = w.openOn(t, "?topics=league:4", "")
	r.next(t)
	if e, _ := r.next(t); e.name != "league_held" || e.data != `{"league_id":4,"version":2}` {
		t.Fatalf("%+v", e)
	}
	w.hub.CloseAll()
	if code, _ := send("Bearer "+token, `{"league_id":4,"version":3}`); code != http.StatusServiceUnavailable {
		t.Fatalf("a wire that is going: %d", code)
	}
}

func TestALeagueIsToldOnceAndAgainIfItDidNotGetThroughOrAMinuteLater(t *testing.T) {
	var mu sync.Mutex
	var got []string
	status := http.StatusOK
	logs := &safeBuffer{}
	f := startForwarder(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/v1/league" || r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		got = append(got, string(bytes.TrimSpace(body)))
		w.WriteHeader(status)
	}), logs)
	sent := func(n int) func() bool {
		return func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == n }
	}
	told := func(league, version int) func() bool {
		return func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.told[dataplatform.LeagueID(league)].version == version
		}
	}

	f.OfferLeague(at(4, 12))
	waitFor(t, told(4, 12))
	f.OfferLeague(at(4, 12)) // as every look says it
	f.OfferLeague(at(5, 1))
	waitFor(t, told(5, 1))

	mu.Lock()
	status = http.StatusServiceUnavailable
	mu.Unlock()
	f.OfferLeague(at(4, 13))
	waitFor(t, sent(3))
	waitFor(t, func() bool { return strings.Contains(logs.String(), `"what":"league"`) })
	mu.Lock()
	status = http.StatusOK
	mu.Unlock()
	if told(4, 13)() {
		t.Fatal("told, though the wire took nothing")
	}
	f.OfferLeague(at(4, 13)) // the next look
	waitFor(t, told(4, 13))

	// A minute on: a wire that has started over since holds no version
	f.mu.Lock()
	last := f.told[4]
	last.at = last.at.Add(-sayAgain)
	f.told[4] = last
	f.mu.Unlock()
	f.OfferLeague(at(4, 13))
	waitFor(t, sent(5))

	mu.Lock()
	defer mu.Unlock()
	if want := []string{`{"league_id":4,"version":12}`, `{"league_id":5,"version":1}`, `{"league_id":4,"version":13}`,
		`{"league_id":4,"version":13}`, `{"league_id":4,"version":13}`}; !slices.Equal(got, want) {
		t.Fatalf("got %v", got)
	}
}

// A copy that is begun anew can be back at the version the wire has before the one in between was sent.
func TestAVersionThatNoLongerHoldsIsNotSent(t *testing.T) {
	f := NewForwarder("http://unused.invalid", token, zerolog.Nop()) // never run: what it would send stays
	f.told[4] = told{version: 1, at: time.Now()}
	f.OfferLeague(at(4, 2))
	if !maps.Equal(f.leagues, map[dataplatform.LeagueID]int{4: 2}) {
		t.Fatalf("to be sent: %v", f.leagues)
	}
	f.OfferLeague(at(4, 1))
	if len(f.leagues) != 0 {
		t.Fatalf("still to be sent: %v", f.leagues)
	}
}
