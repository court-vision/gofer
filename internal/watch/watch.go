package watch

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/rs/zerolog"
)

const (
	// Every is how often each service is asked.
	Every = time.Minute
	// inARow is how many rounds have to agree before a service counts as down, or as back:
	// one missed answer is a deploy or a hiccup.
	inARow = 2
	// late is when a line says how old it is: Discord didn't take it when it was new.
	late = 2 * time.Minute
	// stuck is how long the rounds may stand still before the watcher itself isn't well.
	stuck = 5 * Every
	// again is how often a service that stays as it is, is measured as such.
	again = 10 * Every
	// linesMax is how many lines wait for Discord. Past it the oldest go.
	linesMax = 200
	// refused takes the place of a line's why when Discord won't have it.
	refused = " (Discord refused the rest: it is in the watcher's log)"
)

// service is what the watcher knows of one.
type service struct {
	Service
	down     bool      // as said in Discord
	against  int       // answers in a row that say otherwise
	since    time.Time // when the first of those came
	downFrom time.Time
	measured time.Time // when its last point of service.up was
}

// answer is what came of asking a service: nil when it is up, and how long it took.
type answer struct {
	not  error
	took time.Duration
}

// line is something to say, and when it was so. The text is our own words, and why may
// hold a service's.
type line struct {
	at   time.Time
	text string
	why  string
}

// Watcher asks the services in rounds. Only Run's goroutine touches services and unsaid.
type Watcher struct {
	services []*service
	ask      func(context.Context, Service) error
	tell     func(context.Context, string) error
	now      func() time.Time
	log      zerolog.Logger
	unsaid   []line
	started  bool // the first round's line is made

	mu    sync.Mutex
	heard bool      // Discord took a message: what it says arrives
	round time.Time // when the last round ended
}

// New returns a watcher of those services, which tells what it finds with tell.
func New(services []Service, tell func(context.Context, string) error, log zerolog.Logger) *Watcher {
	w := &Watcher{ask: newAsker(), tell: tell, now: time.Now, log: log}
	for _, s := range services {
		w.services = append(w.services, &service{Service: s})
	}
	return w
}

// Run does a round now and then one every minute, until ctx ends (nil) or nobody can be
// told: Discord doesn't know the webhook (ErrNoWebhook) or takes nothing (ErrRefused).
func (w *Watcher) Run(ctx context.Context) error {
	tick := time.NewTicker(Every)
	defer tick.Stop()
	for {
		if err := w.Round(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// Round asks every service at once, and says what has changed. An error is one of Run's:
// what Discord didn't take for any other reason is said again after the next round.
func (w *Watcher) Round(ctx context.Context) error {
	metrics.Hardware() // the others look when they are asked, and nobody asks this one every minute
	answers := make([]answer, len(w.services))
	var asked sync.WaitGroup
	for i, s := range w.services {
		asked.Add(1)
		go func() {
			defer asked.Done()
			start := time.Now()
			not := w.ask(ctx, s.Service)
			answers[i] = answer{not: not, took: time.Since(start)}
		}()
	}
	asked.Wait()
	if ctx.Err() != nil {
		return nil // stopped halfway: what didn't answer wasn't given the time to
	}

	now := w.now()
	for i, s := range w.services {
		news := w.heed(s, answers[i].not, now)
		s.measure(answers[i], news, now)
	}
	if !w.started {
		w.started = true
		text, why := w.hello(answers)
		w.say(now, text, why)
	}
	err := w.post(ctx, now)
	w.mu.Lock()
	w.round = now
	w.mu.Unlock()
	return err
}

// heed takes a service's answer: one that says what is known changes nothing, and
// inARow that say otherwise are news.
func (w *Watcher) heed(s *service, answer error, now time.Time) (news bool) {
	if answer != nil {
		w.log.Warn().Str("target", s.Name).Str("why", answer.Error()).Msg("no good answer")
	}
	if (answer != nil) == s.down {
		s.against = 0
		return false
	}
	if s.against++; s.against == 1 {
		s.since = now
	}
	if s.against < inARow {
		return false
	}
	s.down, s.against = !s.down, 0
	if s.down {
		s.downFrom = s.since
		w.log.Error().Str("target", s.Name).Str("why", answer.Error()).Msg("down")
		w.say(now, fmt.Sprintf("🔴 **%s** is down", s.Name), ": "+answer.Error())
		return true
	}
	lasted := s.since.Sub(s.downFrom)
	w.log.Info().Str("target", s.Name).Dur("lasted", lasted).Msg("back")
	w.say(now, fmt.Sprintf("🟢 **%s** is back, after %s", s.Name, minutes(lasted)), "")
	return true
}

// hello is the first line: it shows that a message arrives, and who is up. A watcher
// that starts while something is down has forgotten what it said before.
func (w *Watcher) hello(answers []answer) (text, why string) {
	var not []string
	for i, s := range w.services {
		if why := answers[i].not; why != nil {
			not = append(not, "**"+s.Name+"** ("+why.Error()+")")
		}
	}
	text = fmt.Sprintf("👀 Watching %d services from now on.", len(w.services))
	if len(not) == 0 {
		return text + " All of them are up.", ""
	}
	return text, " No good answer yet from " + strings.Join(not, ", ") + "."
}

func (w *Watcher) say(at time.Time, text, why string) {
	w.unsaid = append(w.unsaid, line{at: at, text: text, why: why})
	if over := len(w.unsaid) - linesMax; over > 0 {
		w.unsaid = w.unsaid[over:]
	}
}

// post sends the lines that wait, as few messages as they fit in, oldest first. Of a
// message that Discord refuses for good, the first line goes alone, and without its why if
// that is what is refused: no news is lost, and none waits behind it.
func (w *Watcher) post(ctx context.Context, now time.Time) error {
	for len(w.unsaid) > 0 {
		text, took := message(w.unsaid, now)
		err := w.tell(ctx, text)
		if errors.Is(err, ErrRefused) && took > 1 {
			text, took = message(w.unsaid[:1], now)
			err = w.tell(ctx, text)
		}
		if errors.Is(err, ErrRefused) {
			w.log.Error().Str("text", text).Msg("refused")
			first := w.unsaid[0]
			first.why = refused
			text, _ = message([]line{first}, now)
			err = w.tell(ctx, text)
		}
		if err != nil {
			w.log.Error().Str("why", err.Error()).Int("lines", len(w.unsaid)).Msg("not told")
			if errors.Is(err, ErrNoWebhook) || errors.Is(err, ErrRefused) {
				return err
			}
			return nil
		}
		w.unsaid = w.unsaid[took:]
		w.mu.Lock()
		w.heard = true
		w.mu.Unlock()
	}
	return nil
}

// message is the first of the lines that fit in one message, and how many they are.
func message(lines []line, now time.Time) (string, int) {
	text := ""
	for i, l := range lines {
		add := l.text + l.why
		if age := now.Sub(l.at); age >= late {
			add += " (" + minutes(age) + " ago)"
		}
		if i > 0 {
			add = "\n" + add
		}
		if size(text+add) > messageMax {
			if i > 0 {
				return text, i
			}
			return cut(add), 1
		}
		text += add
	}
	return text, len(lines)
}

// size is how long a text is as UTF-16 counts it.
func size(text string) int {
	n := 0
	for _, r := range text {
		n += utf16.RuneLen(r)
	}
	return n
}

// cut is as much of the text as fits in one message.
func cut(text string) string {
	n := 0
	for i, r := range text {
		if n += utf16.RuneLen(r); n > messageMax {
			return text[:i]
		}
	}
	return text
}

func minutes(d time.Duration) string {
	switch m := int(d.Round(time.Minute) / time.Minute); {
	case m <= 1:
		return "a minute"
	case m < 120:
		return fmt.Sprintf("%d minutes", m)
	default:
		return fmt.Sprintf("%d hours", int(d.Round(time.Hour)/time.Hour))
	}
}

// Health answers GET /health: 200 once a message has arrived in Discord, for as long
// as the rounds go on. A build that can't tell anybody then never takes over from one
// that can.
func (w *Watcher) Health(rw http.ResponseWriter, _ *http.Request) {
	w.mu.Lock()
	heard, round := w.heard, w.round
	w.mu.Unlock()
	rw.Header().Set("Content-Type", "text/plain; charset=utf-8")
	switch {
	case !heard:
		rw.WriteHeader(http.StatusServiceUnavailable)
		_, _ = rw.Write([]byte("no message has reached Discord yet"))
	case w.now().Sub(round) > stuck:
		rw.WriteHeader(http.StatusServiceUnavailable)
		_, _ = rw.Write([]byte("the rounds have stopped"))
	default:
		_, _ = rw.Write([]byte("ok"))
	}
}
