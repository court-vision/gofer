package wire

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/dataplatform"
)

// measured waits for n points of a metric: a stream's come once its handler is through.
func measured(t *testing.T, points func() []metrics.Point, metric string, n int) []string {
	t.Helper()
	var got []string
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
		got = nil
		for _, p := range points() {
			if p.Metric != metric {
				continue
			}
			said := fmt.Sprintf("%s %s", p.Outcome, *p.Subject)
			for _, name := range []string{"status", "end"} {
				if v, ok := p.Labels[name]; ok {
					said += " " + v
				}
			}
			if metric == "wire.push" {
				said += fmt.Sprintf(" %g", *p.Value)
			}
			got = append(got, said)
		}
		if len(got) >= n {
			break
		}
	}
	return got
}

func want(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("measured %q, want %q", got, want)
	}
}

func TestAChangeIsMeasuredByItsAgeWhenItGoesOut(t *testing.T) {
	points, stop := metrics.Recording()
	defer stop()
	w := newWire(t, nil) // it is always 1:30:01
	send := func(path, body string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, w.srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%v %v", resp, err)
		}
		resp.Body.Close()
	}
	change := func(game string, final bool, happened ...string) string {
		var all []string
		for i, at := range happened {
			all = append(all, fmt.Sprintf(`{"play_id":%d,"happened_at":%q}`, i, at))
		}
		return fmt.Sprintf(`{"game_id":%q,"game_date":"2026-12-11","rev":1,"final":%t,"plays":[%s],"gone":[]}`,
			game, final, strings.Join(all, ","))
	}
	const wembys = "0022600400"

	send("/v1/sheet", night) // nobody is there to get it
	send("/v1/plays", playsBody(change(wembys, false, "2026-12-12T01:29:30Z")))
	_, r := w.openOn(t, "?topics=sheet,plays:"+wembys, "")
	r.next(t)
	send("/v1/sheet", night) // nothing in it is new
	send("/v1/sheet", edit(t, `"pts": 22`, `"pts": 24`))
	send("/v1/plays", playsBody(
		change("0022600401", false, "2026-12-12T01:29:50Z"), // nobody follows that game
		change(wembys, false, "2026-12-12T01:29:52Z", "2026-12-12T01:29:56Z")))
	send("/v1/plays", playsBody(change(wembys, false, "2026-12-12T01:29:40Z"))) // a correction of an old one
	send("/v1/plays", playsBody(change(wembys, true, "2026-12-12T01:30:09Z")))  // by a clock ahead of ours

	want(t, measured(t, points, "wire.push", 3), "ok sheet 750", "ok plays 5000", "ok plays 0")
	want(t, measured(t, points, "api.request", 8), "ok POST /v1/sheet 200", "ok POST /v1/plays 200", "ok GET /v1/live/stream 200",
		"ok POST /v1/sheet 200", "ok POST /v1/sheet 200", "ok POST /v1/plays 200", "ok POST /v1/plays 200", "ok POST /v1/plays 200")
}

func TestAStreamIsMeasuredAsItEnds(t *testing.T) {
	points, stop := metrics.Recording()
	defer stop()

	w := newWire(t, func(c *Config) { c.Life = 20 * time.Millisecond })
	_, r := w.openOn(t, "?topics=plays:0022600400,sheet", "")
	for err := error(nil); err == nil; {
		_, err = r.next(t)
	}
	want(t, measured(t, points, "wire.stream", 1), "ok sheet+game life")

	w = newWire(t, nil)
	ctx, leave := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, w.srv.URL+"/v1/live/stream?topics=plays", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	leave()
	resp.Body.Close()
	want(t, measured(t, points, "wire.stream", 2), "ok sheet+game life", "ok plays left")

	_, r = w.open(t, "")
	r.next(t)
	w.hub.CloseAll()
	want(t, measured(t, points, "wire.stream", 3), "ok sheet+game life", "ok plays left", "ok sheet closing")
}

func TestWhyAStreamEnded(t *testing.T) {
	h := NewHub(10, 10, 1)
	st, _, _ := h.join("1.2.3.4", sheetOnly)
	if got := h.whyEnded(st, false); got != endLeft {
		t.Errorf("still in its place: %s", got)
	}
	publish(t, h, night)
	publish(t, h, strings.ReplaceAll(night, "2026-12-11", "2026-12-12"))
	if got := h.whyEnded(st, false); got != endBehind {
		t.Errorf("cut: %s", got)
	}

	points, stop := metrics.Recording()
	defer stop()
	streamed(sheetOnly, time.Minute, endBehind)
	if p := points()[0]; p.Outcome != "refused" || p.Why == nil || *p.Why != "it fell behind" || *p.Value != 60 {
		t.Errorf("%+v", p)
	}
}

func TestWhichChangeHasANewPlay(t *testing.T) {
	const wembys = "0022600400"
	n, tip := newest{}, time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	change := func(minute int, final bool) dataplatform.PlaysChange {
		at := tip.Add(time.Duration(minute) * time.Minute)
		return dataplatform.PlaysChange{GameID: wembys, Final: final, Plays: []dataplatform.GamePlay{{HappenedAt: &at}}}
	}
	for i, one := range []struct {
		change dataplatform.PlaysChange
		is     bool
	}{
		{change(20, false), false}, // the first since the wire started, which may correct an old one
		{change(31, false), true},
		{change(25, false), false},
		{change(32, true), true},
		{change(12, true), false}, // a correction after the end
	} {
		if _, is := n.played(one.change); is != one.is {
			t.Errorf("%d: %t", i, is)
		}
	}
}
