package ports

import (
	"context"
	"time"

	"example.com/card-attrs/gateway/internal/domain/catalog"
)

// Значения поля event обязательных записей лога (контракт, раздел 5).
const (
	EventBatch           = "batch"
	EventCard            = "card_event"
	EventRetry           = "retry"
	EventRecovered       = "recovered"
	EventDLQ             = "dlq"
	EventSnapshotWritten = "snapshot_written"
	EventSnapshotLoaded  = "snapshot_loaded"
	EventViewSwap        = "view_swap"
	EventService         = "service"
)

// Значения label route метрик HTTP: шаблоны путей без конкретного артикула.
const (
	RouteHealth  = "/health"
	RouteMetrics = "/metrics"
	RouteKeys    = "/v1/keys"
	RouteBatch   = "/v1/attrs/batch"
	RouteState   = "/v1/articles/{article}/state"
	RouteOther   = "other"
)

// BatchCells считает ячейки ответа батча по статусам для batch_cells_total.
type BatchCells struct {
	Present, Absent, Unparsed, NotFound int
}

// Metrics обновляют сценарии и HTTP-слой (контракт, раздел 4).
type Metrics interface {
	ObserveNormalized(cells []catalog.Cell) // normalize_cells_total
	ConsumerEvent(topic, result string)
	ObserveFreshness(d time.Duration) // event_freshness_seconds
	ConsumerDLQ(topic, reason string)
	ConsumerRetry(topic string)
	SetLag(topic string, partition int, lag int64)
	SnapshotLoad(result AttemptResult)
	SetSnapshot(version int64, at time.Time)
	ObserveSnapshotDuration(d time.Duration)
	ObserveHTTP(route string, status int, d time.Duration)
	ObserveBatch(articles, bytes int, cells BatchCells)
}

// LogViewSwap пишет запись view_swap о представлении, опубликованном ядром.
func LogViewSwap(ctx context.Context, overlay, applied, rows int64) {
	Logger(ctx).Info("view published", "event", EventViewSwap, "overlay_rows", overlay, "applied", applied, "rows", rows)
}
