package task

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"time"

	"gofer/internal/pipeline"
	"gofer/internal/reporter"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

// TriggerTask calls one of the data-platform's endpoints for a job, each time it is asked to.
// Retries are handled by the pipeline client.
// If Reporter is set, it hears of each call, and logs the ones that failed.
//
// Every call gets a fresh correlation id. It travels to the data-platform as
// X-Correlation-ID (echoed on its http_request log line) and is logged here on
// trigger_succeeded / run_failed, so one id joins a call to the
// request it produced downstream.
type TriggerTask struct {
	Client   *pipeline.Client
	Method   string // empty = POST
	Endpoint string // path, plus optional query string, appended to the client's base URL
	JobName  string // what the run is reported as
	Log      zerolog.Logger
	Reporter *reporter.Reporter // optional; nil = its runs aren't measured
	// CheckStatus also fails a 2xx answer whose body says status "error" (a
	// pipeline endpoint that ran its pipeline and reports how it went).
	CheckStatus bool
}

// Ask makes the call, with body as its request (nil = none), and returns the answer of one
// that succeeded.
func (t *TriggerTask) Ask(ctx context.Context, body []byte) (answer string, err error) {
	cid := uuid.NewString()
	log := t.Log.With().Str("correlation_id", cid).Logger()

	triggeredAt := time.Now()
	result := t.Client.Call(ctx, cmp.Or(t.Method, http.MethodPost), t.Endpoint, cid, body)
	if t.CheckStatus && result.Success {
		if err := pipeline.ReportedError(result.ResponseBody); err != nil {
			result.Success, result.Error = false, err
		}
	}
	took := time.Since(triggeredAt)
	if t.Reporter != nil {
		t.Reporter.Report(reporter.Run{Job: t.JobName, At: triggeredAt, Took: took, Tries: result.Attempts, Request: cid,
			Status: result.StatusCode, Answer: result.ResponseBody, Err: result.Error, FromClock: true}) // every call here is a clock's
	}

	if !result.Success {
		return "", fmt.Errorf("trigger failed after %d attempts: %w", result.Attempts, result.Error)
	}
	log.Info().
		Int("attempts", result.Attempts).
		Int("status_code", result.StatusCode).
		Dur("duration", result.Duration).
		Msg("trigger_succeeded")
	return result.ResponseBody, nil
}
