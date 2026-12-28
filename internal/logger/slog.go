package logger

import (
	"context"
	"log/slog"

	"github.com/rs/zerolog"
)

// Slog is log for a library that writes to Go's own logger (the metrics client):
// its lines come out as ours do, with the message as the event too.
func Slog(log zerolog.Logger) *slog.Logger { return slog.New(bridge{log: log}) }

type bridge struct {
	log   zerolog.Logger
	group string // put before the names that follow, "outer.inner."
}

func levelOf(l slog.Level) zerolog.Level {
	switch {
	case l >= slog.LevelError:
		return zerolog.ErrorLevel
	case l >= slog.LevelWarn:
		return zerolog.WarnLevel
	case l >= slog.LevelInfo:
		return zerolog.InfoLevel
	default:
		return zerolog.DebugLevel
	}
}

func (b bridge) Enabled(_ context.Context, l slog.Level) bool { return levelOf(l) >= b.log.GetLevel() }

func (b bridge) Handle(_ context.Context, r slog.Record) error {
	line := b.log.WithLevel(levelOf(r.Level)).Str("event", r.Message)
	r.Attrs(func(a slog.Attr) bool {
		line = line.Interface(b.group+a.Key, a.Value.Resolve().Any())
		return true
	})
	line.Msg(r.Message)
	return nil
}

func (b bridge) WithAttrs(attrs []slog.Attr) slog.Handler {
	with := b.log.With()
	for _, a := range attrs {
		with = with.Interface(b.group+a.Key, a.Value.Resolve().Any())
	}
	b.log = with.Logger()
	return b
}

func (b bridge) WithGroup(name string) slog.Handler {
	b.group += name + "."
	return b
}
