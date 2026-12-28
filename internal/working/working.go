// Package working answers GET /working for a service whose process can be up while its
// work stands still: the clock and the flows, asked by the watcher (internal/watch).
package working

import (
	"fmt"
	"net/http"
	"time"
)

// idle is how long the clock and the flows may go without getting anything done. The
// availability read comes round every two minutes, day and night, and the news every five.
const idle = 10 * time.Minute

// Handler answers 200 while last, when the service last got something done, is recent,
// and otherwise 503 with the reason in words. A service that has only just started has
// that long to do its first.
func Handler(last func() time.Time) http.HandlerFunc {
	started := time.Now()
	return func(w http.ResponseWriter, _ *http.Request) {
		at := last()
		if at.Before(started) {
			at = started
		}
		code, text := answer(time.Since(at))
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(text))
	}
}

func answer(quiet time.Duration) (int, string) {
	if quiet > idle {
		return http.StatusServiceUnavailable, fmt.Sprintf("nothing got done for %d minutes", int(quiet.Minutes()))
	}
	return http.StatusOK, "ok"
}
