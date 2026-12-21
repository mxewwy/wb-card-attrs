// Package logx задаёт формат лога (контракт, раздел 5): строка JSON с полями
// ts, level, msg и event; запись без event получает "service".
package logx

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"time"

	"example.com/card-attrs/gateway/internal/ports"
)

// New создаёт JSON-логгер; неизвестный level означает info.
func New(w io.Writer, level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: lvl,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.TimeKey:
				return slog.String("ts", a.Value.Time().UTC().Format(time.RFC3339Nano))
			case slog.LevelKey:
				return slog.String("level", strings.ToLower(a.Value.String()))
			}
			return a
		},
	})
	return slog.New(&eventHandler{Handler: h})
}

// eventHandler добавляет поле event записям, у которых его нет.
type eventHandler struct {
	slog.Handler
	hasEvent bool
}

func (h *eventHandler) Handle(ctx context.Context, r slog.Record) error {
	if !h.hasEvent {
		found := false
		r.Attrs(func(a slog.Attr) bool {
			found = a.Key == "event"
			return !found
		})
		if !found {
			r.AddAttrs(slog.String("event", ports.EventService))
		}
	}
	return h.Handler.Handle(ctx, r)
}

func (h *eventHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	has := h.hasEvent
	for _, a := range attrs {
		if a.Key == "event" {
			has = true
		}
	}
	return &eventHandler{Handler: h.Handler.WithAttrs(attrs), hasEvent: has}
}

func (h *eventHandler) WithGroup(name string) slog.Handler {
	return &eventHandler{Handler: h.Handler.WithGroup(name), hasEvent: h.hasEvent}
}
