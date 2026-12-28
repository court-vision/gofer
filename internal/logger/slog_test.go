package logger

import (
	"bytes"
	"testing"

	"github.com/rs/zerolog"
)

func TestSlogWritesOurLines(t *testing.T) {
	var out bytes.Buffer
	log := Slog(zerolog.New(&out).Level(zerolog.InfoLevel).With().Str("service", "notifier").Logger())
	log.Debug("quiet")
	log.With("to", "proxy").WithGroup("batch").Warn("metrics_refused", "points", 3)
	want := `{"level":"warn","service":"notifier","to":"proxy","event":"metrics_refused","batch.points":3,"message":"metrics_refused"}` + "\n"
	if out.String() != want {
		t.Errorf("got  %swant %s", out.String(), want)
	}
}
