package logimpl

import (
	"context"
	"errors"
	"log/slog"
)

// canceledLevelHandler wraps a handler to lower ERROR records whose single
// top-level "err" attribute reaches context.Canceled via errors.Unwrap.
type canceledLevelHandler struct {
	h     slog.Handler
	level slog.Level
}

func (ch *canceledLevelHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	return ch.h.Enabled(ctx, lvl)
}

func (ch *canceledLevelHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError && ch.level < r.Level && recordErrIsCanceled(r) {
		if !ch.h.Enabled(ctx, ch.level) {
			return nil
		}
		r.Level = ch.level
	}
	return ch.h.Handle(ctx, r)
}

func (ch *canceledLevelHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return &canceledLevelHandler{h: ch.h.WithAttrs(as), level: ch.level}
}

func (ch *canceledLevelHandler) WithGroup(name string) slog.Handler {
	return &canceledLevelHandler{h: ch.h.WithGroup(name), level: ch.level}
}

// recordErrIsCanceled inspects only the record's own top-level "err" attribute.
// Multiple "err" attributes and non-error values keep the record.
func recordErrIsCanceled(r slog.Record) bool {
	var err error
	count := 0
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != "err" {
			return true
		}
		count++
		if a.Value.Kind() == slog.KindAny {
			err, _ = a.Value.Any().(error)
		}
		return count < 2
	})
	return count == 1 && isSingleChainCanceled(err)
}

// isSingleChainCanceled follows only standard errors.Unwrap steps, so multi-cause
// errors stop the walk. A panicking Unwrap (e.g. a typed nil) keeps the record.
func isSingleChainCanceled(err error) (canceled bool) {
	defer func() {
		if recover() != nil {
			canceled = false
		}
	}()
	for err != nil {
		if err == context.Canceled {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}
