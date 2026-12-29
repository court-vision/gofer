package watch

import (
	"errors"
	"fmt"
	"time"

	"github.com/court-vision/moxie/clients/go/metrics"
)

// up has no rule about a service that is down: Discord hears of that from the watcher itself,
// at once and whether or not the proxy is there. What the watcher can't tell anybody is that
// it no longer runs. A reader takes a service whose last point is old for one it knows
// nothing of: the watcher or the proxy is silent.
var up = metrics.New(metrics.Spec{
	Name: "service.up", Subject: "service", Unit: "ms",
	About: "Whether a service is up, by the watcher's rounds: a point when that changes, and one every ten minutes. Its value is how long the health check took",
	Silent: []metrics.Silent{{Hours: 2, Level: metrics.Warning, Title: "Nobody asks whether our services are up",
		Do: "Look at the watcher on Railway: its last deploy, and its log. Until it runs again nothing tells you that a service is down."}},
})

// measure sends how the service is: as it changes, and again when its last point is old. An
// answer that says otherwise than what is known says nothing yet: the next ones settle it.
func (s *service) measure(a answer, news bool, now time.Time) {
	if unsettled := (a.not != nil) != s.down; unsettled || (!news && now.Sub(s.measured) < again) {
		return
	}
	s.measured = now
	if a.not != nil {
		up.Failed(fixed(a.not), metrics.On(s.Name))
		return
	}
	up.OK(metrics.On(s.Name), metrics.Took(a.took))
}

// fixed is why a service isn't up in words of our own: a point never holds what a service wrote.
func fixed(not error) string {
	var r refusal
	if errors.As(not, &r) {
		return fmt.Sprintf("answered %d", r.status)
	}
	return "no answer"
}
