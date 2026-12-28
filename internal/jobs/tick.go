package jobs

import (
	"context"
	"time"

	"gofer/internal/ingress"

	"github.com/court-vision/moxie/clients/go/metrics"
	"github.com/court-vision/typestry/go/dataplatform"
	"github.com/rs/zerolog"
)

var beats = metrics.New(metrics.Spec{
	Name: "clock.beat", About: "A beat of the clock for an outside source. Its value is how long Restate took to take it",
	Subject: "source", Unit: "ms",
	Alerts: []metrics.InARow{{Count: 3, Level: metrics.Critical, Title: "The clock's beats don't get into the flows",
		Do: "Until they do, nothing reads the injuries or the news. Look at the service restate on Railway, and at the clock's log " +
			"(tick_failed) for what it answered. If it knows no Source object, restart flows, which registers it."}},
})

// sourceTick is the clock's beat for an outside source: it tells the source's object
// in the flows that the time has come, and the object has the source read, reads it
// again when that wasn't answered, passes on what changed, and reports each read as a run
// of this job. The beat is measured by itself (clock.beat).
//
// One that Restate doesn't take is sent again until the job's timeout, further apart each
// time, since the next beat of the daily and the weekly source is a long way off.
type sourceTick struct {
	flows  *ingress.Client
	source string // the object's key (ingress.Sources)
	log    zerolog.Logger
	retry  time.Duration // before the second try; it doubles, to a minute (zero: 2 s)
}

func (t sourceTick) Name() string { return "tick:" + t.source }

func (t sourceTick) Run(ctx context.Context) error {
	start := time.Now()
	beat := ingress.Message{Object: dataplatform.SourceObject, Key: t.source, Handler: dataplatform.SourceTickCommand,
		Body: dataplatform.Tick{At: start.UTC()}}
	wait := t.retry
	if wait == 0 {
		wait = 2 * time.Second
	}
	for tries := 1; ; tries++ {
		err := t.flows.Send(ctx, beat)
		if err == nil {
			took := time.Since(start)
			t.log.Info().Int("tries", tries).Dur("duration", took).Msg("tick_sent")
			beats.OK(metrics.On(t.source), metrics.At(start), metrics.Took(took))
			return nil
		}
		t.log.Warn().Err(err).Int("tries", tries).Msg("tick_not_taken")
		select {
		case <-time.After(wait):
			wait = min(wait*2, time.Minute)
			continue
		case <-ctx.Done():
		}
		took := time.Since(start)
		t.log.Error().Err(err).Int("tries", tries).Dur("duration", took).Msg("tick_failed")
		beats.Failed("Restate didn't take it", metrics.On(t.source), metrics.At(start), metrics.Took(took),
			metrics.Detail(map[string]int{"tries": tries}))
		return err
	}
}
