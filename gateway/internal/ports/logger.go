package ports

import (
	"context"
	"log/slog"
)

// loggerKey неэкспортируемый, чтобы логгер в контексте ставил только WithLogger.
type loggerKey struct{}

// WithLogger кладёт логгер в контекст. Точка входа делает это один раз для
// корневого контекста, и сценарии с адаптерами пишут лог через него.
func WithLogger(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, l)
}

// Logger возвращает логгер из контекста. Без него запись уходит в
// slog.Default(), а не теряется: так ведёт себя код, вызванный в обход точки входа.
func Logger(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok && l != nil {
		return l
	}
	return slog.Default()
}
