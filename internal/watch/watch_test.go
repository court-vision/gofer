package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/rs/zerolog"
)

// night is a watcher over a clock of its own: each round is a minute after the last, a
// service is down while down says why, and said is what Discord took.
type night struct {
	*Watcher
	t       *testing.T
	at      time.Time
	down    map[string]string
	gone    map[string]error // the same, by the error itself
	refuses error
	said    []string
}

func watching(t *testing.T, names ...string) *night {
	n := &night{t: t, at: time.Date(2026, 12, 28, 2, 0, 0, 0, time.UTC), down: map[string]string{}, gone: map[string]error{}}
	var services []Service
	for _, name := range names {
		services = append(services, Service{Name: name, URL: "http://" + name + ".test/health"})
	}
	n.Watcher = New(services, func(_ context.Context, text string) error {
		if n.refuses != nil {
			return n.refuses
		}
		n.said = append(n.said, text)
		return nil
	}, zerolog.Nop())
	n.now = func() time.Time { return n.at }
	n.ask = func(_ context.Context, s Service) error {
		if why := n.down[s.Name]; why != "" {
			return errors.New(why)
		}
		return n.gone[s.Name]
	}
	return n
}

// rounds lets that many go by and returns what was said in them.
func (n *night) rounds(count int) []string {
	n.t.Helper()
	n.said = nil
	for range count {
		if err := n.Round(n.t.Context()); err != nil {
			n.t.Fatalf("Round = %v", err)
		}
		n.at = n.at.Add(Every)
	}
	return n.said
}

func (n *night) want(got []string, want ...string) {
	n.t.Helper()
	if !slices.Equal(got, want) {
		n.t.Fatalf("said %q, want %q", got, want)
	}
}

func TestAServiceGoesDownAndComesBack(t *testing.T) {
	n := watching(t, "api", "moxie")
	n.want(n.rounds(3), "👀 Watching 2 services from now on. All of them are up.")

	n.down["api"] = "answered 503"
	n.want(n.rounds(1)) // one miss is a hiccup
	n.want(n.rounds(1), "🔴 **api** is down: answered 503")
	n.want(n.rounds(5))

	delete(n.down, "api")
	n.want(n.rounds(1)) // one answer is too
	n.want(n.rounds(1), "🟢 **api** is back, after 7 minutes")
	n.want(n.rounds(3))
}

func TestMissesThatDontFollowEachOtherSayNothing(t *testing.T) {
	n := watching(t, "api")
	n.rounds(1)
	for range 4 {
		n.down["api"] = "no answer in time"
		n.want(n.rounds(1))
		delete(n.down, "api")
		n.want(n.rounds(1))
	}
}

func TestWhatHappensTogetherIsOneMessage(t *testing.T) {
	n := watching(t, "api", "moxie", "website")
	n.rounds(1)
	n.down["api"], n.down["moxie"] = "answered 503", "nothing listens there"
	n.want(n.rounds(2), "🔴 **api** is down: answered 503\n🔴 **moxie** is down: nothing listens there")
}

func TestTheFirstMessageNamesWhoDidntAnswer(t *testing.T) {
	n := watching(t, "api", "moxie")
	n.down["moxie"] = "answered 503"
	n.want(n.rounds(1), "👀 Watching 2 services from now on. No good answer yet from **moxie** (answered 503).")
	n.want(n.rounds(1), "🔴 **moxie** is down: answered 503")
}

func TestWhatDiscordDidntTakeIsSaidLater(t *testing.T) {
	n := watching(t, "api")
	n.rounds(1)
	n.down["api"], n.refuses = "answered 503", errors.New("Discord answered 503")
	n.want(n.rounds(2))
	delete(n.down, "api")
	n.want(n.rounds(3)) // back, and that isn't taken either
	n.refuses = nil
	n.want(n.rounds(1), "🔴 **api** is down: answered 503 (4 minutes ago)\n🟢 **api** is back, after 2 minutes (2 minutes ago)")
	n.want(n.rounds(1))
}

func TestAWebhookDiscordDoesntKnowStopsTheWatcher(t *testing.T) {
	n := watching(t, "api")
	n.refuses = ErrNoWebhook
	if err := n.Run(t.Context()); !errors.Is(err, ErrNoWebhook) {
		t.Fatalf("Run = %v, want ErrNoWebhook", err)
	}
}

func TestWhatDiscordRefusesLosesNoNews(t *testing.T) {
	n := watching(t, "api", "moxie", "website")
	n.rounds(1)
	var took []string
	busy := false
	n.tell = func(_ context.Context, text string) error {
		switch {
		case strings.Contains(text, "odd"):
			return ErrRefused
		case busy:
			return errors.New("Discord answered 503")
		}
		took = append(took, text)
		return nil
	}
	n.down["api"], n.down["moxie"], busy = "answered 503", "odd", true
	n.down["website"] = "answered 502"
	n.rounds(2)
	n.want(took)
	busy = false
	n.rounds(1)
	want := []string{
		"🔴 **api** is down: answered 503",
		"🔴 **moxie** is down" + refused,
		"🔴 **website** is down: answered 502",
	}
	n.want(took, want...)
	delete(n.down, "api")
	n.rounds(3)
	n.want(took, append(want, "🟢 **api** is back, after 3 minutes")...)
}

func TestADiscordThatRefusesEverythingStopsTheWatcher(t *testing.T) {
	n := watching(t, "api")
	n.refuses = ErrRefused
	if err := n.Run(t.Context()); !errors.Is(err, ErrRefused) {
		t.Fatalf("Run = %v, want ErrRefused", err)
	}
}

func TestWhoIsUpIsMeasured(t *testing.T) {
	points, stop := metrics.Recording()
	defer stop()
	seen := 0
	// measured lets that many rounds go by and wants those points of them.
	n := watching(t, "api", "clock")
	measured := func(rounds int, want ...string) {
		t.Helper()
		n.rounds(rounds)
		var got []string
		for _, p := range points()[seen:] {
			said := fmt.Sprintf("%s %s %s", *p.Subject, p.Metric, p.Outcome)
			if p.Why != nil {
				said += ": " + *p.Why
			}
			if (p.Value != nil) != (p.Outcome == "ok") {
				t.Errorf("%s: a value of %v", said, p.Value)
			}
			got = append(got, said)
		}
		seen += len(got)
		n.want(got, want...)
	}
	const apiUp, clockUp = "api service.up ok", "clock service.up ok"
	measured(1, apiUp, clockUp)
	measured(9) // nothing has changed
	measured(1, apiUp, clockUp)

	n.gone["clock"] = refusal{status: 503, words: "nothing got done for 12 minutes"}
	measured(1) // one miss settles nothing
	measured(1, "clock service.up failed: answered 503")
	n.gone["clock"] = errors.New("nothing listens there")
	measured(7)
	measured(1, apiUp)
	measured(2, "clock service.up failed: no answer")

	delete(n.gone, "clock")
	measured(1)
	measured(1, clockUp)

	// A miss as its ten minutes are over: the point waits for an answer that settles it.
	measured(5)
	n.gone["api"] = errors.New("it hung up")
	measured(1)
	delete(n.gone, "api")
	measured(1, apiUp)
}

func TestARoundThatIsStoppedSaysNothing(t *testing.T) {
	n := watching(t, "api")
	n.rounds(2)
	n.said, n.down["api"] = nil, "no answer in time"
	stopped, stop := context.WithCancel(t.Context())
	stop()
	for range 3 {
		if err := n.Round(stopped); err != nil {
			t.Fatal(err)
		}
	}
	n.want(n.said)
	if err := n.Run(stopped); err != nil {
		t.Fatalf("Run = %v, want nil when it is told to stop", err)
	}
}

func TestHealth(t *testing.T) {
	n := watching(t, "api")
	health := func(want int) {
		t.Helper()
		rec := httptest.NewRecorder()
		n.Health(rec, nil)
		if rec.Code != want {
			t.Fatalf("health = %d %q, want %d", rec.Code, rec.Body, want)
		}
	}
	health(http.StatusServiceUnavailable)
	n.refuses = errors.New("Discord answered 500")
	n.rounds(1)
	health(http.StatusServiceUnavailable) // nobody has heard of it yet
	n.refuses = nil
	n.rounds(1)
	health(http.StatusOK)
	n.at = n.at.Add(stuck)
	health(http.StatusServiceUnavailable) // the rounds have stopped
}

func TestLongNewsIsSeveralMessages(t *testing.T) {
	at := time.Now()
	var lines []line
	for i := range 50 {
		lines = append(lines, line{at: at, text: fmt.Sprintf("%02d %s", i, strings.Repeat("🔴", 50))})
	}
	var all []string
	for rest := lines; len(rest) > 0; {
		text, took := message(rest, at)
		if n := len(utf16.Encode([]rune(text))); n > messageMax || took == 0 {
			t.Fatalf("a message of %d characters with %d lines", n, took)
		}
		all = append(all, strings.Split(text, "\n")...)
		rest = rest[took:]
	}
	if len(all) != 50 || !strings.HasPrefix(all[49], "49 ") {
		t.Fatalf("%d lines came through", len(all))
	}
	if text, took := message([]line{{at: at, text: "é" + strings.Repeat("🔴", 3000)}}, at); took != 1 || size(text) != messageMax-1 {
		t.Fatalf("one long line: %d lines, %d characters", took, size(text))
	}
}

func TestAsk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/up":
		case "/says":
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("nothing got done for 12 minutes\nand more"))
		case "/page":
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>"))
		case "/hangup":
			panic(http.ErrAbortHandler)
		}
	}))
	defer srv.Close()
	gone := httptest.NewServer(nil)
	gone.Close()
	ask := newAsker()
	for address, want := range map[string]string{
		srv.URL + "/up":     "",
		srv.URL + "/says":   "answered 503, nothing got done for 12 minutes",
		srv.URL + "/page":   "answered 502",
		srv.URL + "/hangup": "it hung up",
		gone.URL:            "nothing listens there",
	} {
		got := ""
		if err := ask(t.Context(), Service{Name: "x", URL: address}); err != nil {
			got = err.Error()
		}
		if got != want {
			t.Errorf("%s: %q, want %q", address, got, want)
		}
	}
	late, cancel := context.WithTimeout(t.Context(), time.Nanosecond)
	defer cancel()
	if err := ask(late, Service{Name: "x", URL: srv.URL}); err == nil || err.Error() != "no answer in time" {
		t.Errorf("a late answer = %v", err)
	}
}

// The webhook's address lets anybody post, so no error may hold it.
func TestDiscord(t *testing.T) {
	var body map[string]any
	status := http.StatusNoContent
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query(); got.Get("wait") != "true" || got.Get("thread_id") != "7" {
			t.Errorf("asked with %q: want wait=true, and what the address had", r.URL.RawQuery)
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		if status == http.StatusFound {
			w.Header().Set("Location", "https://elsewhere.test/secret")
		}
		w.WriteHeader(status)
	}))
	tell := NewDiscord(srv.URL + "/secret?thread_id=7")
	if err := tell(t.Context(), "hello @everyone"); err != nil {
		t.Fatal(err)
	}
	mentions, _ := body["allowed_mentions"].(map[string]any)
	parse, isList := mentions["parse"].([]any)
	if body["content"] != "hello @everyone" || !isList || len(parse) != 0 {
		t.Fatalf("sent %v: want the text, with nobody rung", body)
	}

	for code, want := range map[int]error{401: ErrNoWebhook, 404: ErrNoWebhook, 400: ErrRefused, 302: nil, 403: nil, 429: nil, 500: nil} {
		status = code
		err := tell(t.Context(), "x")
		final := errors.Is(err, ErrNoWebhook) || errors.Is(err, ErrRefused)
		if err == nil || final != (want != nil) || (final && !errors.Is(err, want)) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%d: %v", code, err)
		}
	}
	srv.Close()
	if err := tell(t.Context(), "x"); err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "127.0.0.1") {
		t.Errorf("a call that failed: %v", err)
	}
}

func TestLoadConfig(t *testing.T) {
	load := func(webhook, services string) (Config, error) {
		return LoadConfig(func(key string) string {
			return map[string]string{"ALERT_WEBHOOK_URL": webhook, "WATCH_SERVICES": services}[key]
		})
	}
	cfg, err := load("https://discord.test/secret", "\n api=https://api.test/health\nclock=http://clock.internal:8080/working?x=1 \n")
	want := []Service{{Name: "api", URL: "https://api.test/health"}, {Name: "clock", URL: "http://clock.internal:8080/working?x=1"}}
	if err != nil || cfg.Port != "8086" || !slices.Equal(cfg.Services, want) {
		t.Fatalf("%+v, %v", cfg, err)
	}
	for _, bad := range [][2]string{
		{"", "api=https://api.test"},
		{"http://discord.test/secret", "api=https://api.test"},
		{"discord.test/secret%zz", "api=https://api.test"},
		{"https://discord.test/secret", ""},
		{"https://discord.test/secret", "https://api.test"},
		{"https://discord.test/secret", "api=api.test/health"},
		{"https://discord.test/secret", "api=http://:8080/health"}, // a reference that came to nothing
		{"https://discord.test/secret", "api=https://a.test api=https://b.test"},
	} {
		if _, err := load(bad[0], bad[1]); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("%q: %v", bad, err)
		}
	}
}
