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
// If Reporter is set, an execution report is pushed to the data-platform after each call.
//
// Every call gets a fresh correlation id. It travels to the data-platform as
// X-Correlation-ID (echoed on its http_request log line) and is logged here on
// trigger_succeeded / trigger_failed, so one id joins a call to the
// request it produced downstream.
type TriggerTask struct {
	Client   *pipeline.Client
	Method   string // empty = POST
	Endpoint string // path, plus optional query string, appended to the client's base URL
	JobName  string // the job_name sent in run reports to /v1/internal/cron/job-runs
	Log      zerolog.Logger
	Reporter *reporter.Reporter // optional; nil = no push reporting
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
	completedAt := time.Now()
	durationMs := completedAt.Sub(triggeredAt).Milliseconds()

	if t.Reporter != nil {
		var httpStatus *int
		if result.StatusCode != 0 {
			s := result.StatusCode
			httpStatus = &s
		}
		var errMsg *string
		if result.Error != nil {
			s := result.Error.Error()
			errMsg = &s
		}
		res := "success"
		if !result.Success {
			res = "failure"
		}
		t.Reporter.Report(
			t.JobName,
			triggeredAt,
			completedAt,
			durationMs,
			res,
			httpStatus,
			result.Attempts,
			errMsg,
			result.ResponseBody,
			true, // every call here is a clock's
		)
	}

	if !result.Success {
		log.Error().
			Err(result.Error).
			Int("attempts", result.Attempts).
			Int("status_code", result.StatusCode).
			Dur("duration", result.Duration).
			Msg("trigger_failed")
		return "", fmt.Errorf("trigger failed after %d attempts: %w", result.Attempts, result.Error)
	}
	log.Info().
		Int("attempts", result.Attempts).
		Int("status_code", result.StatusCode).
		Dur("duration", result.Duration).
		Msg("trigger_succeeded")
	return result.ResponseBody, nil
}
