package flows

import (
	"context"
	"encoding/json"
	"fmt"

	"gofer/internal/reporter"

	"github.com/court-vision/typestry/go/metrics"
)

// Metrics is the metrics proxy (the repo moxie), with its own token. It has no clock of its
// own: its two jobs are the calendar's. Both are runs of a job like any other, and are
// reported to the data platform as they are.
type Metrics struct{ client }

// NewMetrics returns a client; reports hears of each run of a job.
func NewMetrics(baseURL, token string, reports *reporter.Reporter) *Metrics {
	return &Metrics{newClient(baseURL, token, reports)}
}

// RunJob runs one of its jobs, and says when that comes round again.
func (m *Metrics) RunJob(ctx context.Context, job string) (metrics.JobDone, error) {
	var done metrics.JobDone
	_, err := m.as(job).send(ctx, metricsTimeout, metrics.RunJobPath(job), struct{}{}, func(raw []byte) error {
		if err := json.Unmarshal(raw, &done); err != nil || done.DueAt.IsZero() {
			return fmt.Errorf("unreadable answer: %.300s", raw)
		}
		return nil
	})
	return done, err
}

// ReadTimers lists when each of its jobs comes round.
func (m *Metrics) ReadTimers(ctx context.Context) (metrics.Timers, error) {
	var list metrics.Timers
	_, err := m.send(ctx, quickTimeout, metrics.ReadTimersPath(), struct{}{}, func(raw []byte) error {
		if err := json.Unmarshal(raw, &list); err != nil || list.Timers == nil {
			return fmt.Errorf("unreadable answer: %.300s", raw)
		}
		return nil
	})
	return list, err
}
