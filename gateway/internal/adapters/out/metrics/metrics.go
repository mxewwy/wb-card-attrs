// Package metrics регистрирует метрики Prometheus (контракт, раздел 4) и
// реализует ports.Metrics. Серии с известными значениями label создаются
// сразу с нулём: проверка считает приросты и не должна гадать, нет серии или
// она равна нулю.
package metrics

import (
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/ports"
)

// Registry содержит все метрики сервиса.
type Registry struct {
	reg *prometheus.Registry

	HTTPRequests *prometheus.CounterVec
	HTTPDuration *prometheus.HistogramVec

	BatchArticles      prometheus.Histogram
	BatchCells         *prometheus.CounterVec
	BatchResponseBytes prometheus.Histogram

	NormalizeCells *prometheus.CounterVec

	ConsumerEvents  *prometheus.CounterVec
	ConsumerDLQs    *prometheus.CounterVec
	ConsumerRetries *prometheus.CounterVec
	ConsumerLag     *prometheus.GaugeVec
	Freshness       prometheus.Histogram

	SnapshotVersion  prometheus.Gauge
	SnapshotDuration prometheus.Histogram
	SnapshotLoads    *prometheus.CounterVec

	snapshotAt atomic.Int64 // время последнего записанного или загруженного снапшота, наносекунды Unix
}

// New создаёт отдельный реестр с метриками. topic нужен для нулевых серий
// консьюмера, stats отдаёт метрики датасета из ядра.
func New(topic string, stats StatsFunc) *Registry {
	reg := prometheus.NewRegistry()
	f := promauto.With(reg)
	r := &Registry{
		reg: reg,
		HTTPRequests: f.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total", Help: "HTTP responses by route template and status.",
		}, []string{"route", "status"}),
		HTTPDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "HTTP request duration by route template.",
			Buckets: []float64{.0005, .001, .0025, .005, .01, .02, .05, .1, .25, .5, 1, 2.5},
		}, []string{"route"}),
		BatchArticles: f.NewHistogram(prometheus.HistogramOpts{
			Name: "batch_articles", Help: "Batch size in articles.",
			Buckets: []float64{1, 10, 30, 100, 200, 500, 1000},
		}),
		BatchCells: f.NewCounterVec(prometheus.CounterOpts{
			Name: "batch_cells_total", Help: "Cells returned by batch responses by status: present, absent, unparsed, not_found.",
		}, []string{"status"}),
		BatchResponseBytes: f.NewHistogram(prometheus.HistogramOpts{
			Name: "batch_response_bytes", Help: "Batch response body size in bytes.",
			Buckets: prometheus.ExponentialBuckets(256, 2, 10),
		}),
		NormalizeCells: f.NewCounterVec(prometheus.CounterOpts{
			Name: "normalize_cells_total", Help: "Cells produced by the normalization pipeline by key and status.",
		}, []string{"key", "status"}),
		ConsumerEvents: f.NewCounterVec(prometheus.CounterOpts{
			Name: "consumer_events_total", Help: "Consumed messages by topic and result: applied, duplicate, stale, error.",
		}, []string{"topic", "result"}),
		ConsumerDLQs: f.NewCounterVec(prometheus.CounterOpts{
			Name: "consumer_dlq_total", Help: "Messages sent to DLQ by topic and reason.",
		}, []string{"topic", "reason"}),
		ConsumerRetries: f.NewCounterVec(prometheus.CounterOpts{
			Name: "consumer_retries_total", Help: "Retries of transient broker operations by topic.",
		}, []string{"topic"}),
		ConsumerLag: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "consumer_lag", Help: "Consumer lag by topic and partition.",
		}, []string{"topic", "partition"}),
		Freshness: f.NewHistogram(prometheus.HistogramOpts{
			Name: "event_freshness_seconds", Help: "Time from occurred_at to successful Apply; source timestamp has one-second resolution; negative clock skew is clamped to zero.",
			Buckets: []float64{1, 2, 5, 10, 30, 60, 120, 300, 600, 3600},
		}),
		SnapshotVersion: f.NewGauge(prometheus.GaugeOpts{
			Name: "snapshot_version", Help: "Version of the last written or loaded snapshot.",
		}),
		SnapshotDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name: "snapshot_duration_seconds", Help: "Snapshot write duration.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}),
		SnapshotLoads: f.NewCounterVec(prometheus.CounterOpts{
			Name: "snapshot_load_total", Help: "Snapshot version load attempts at startup by result.",
		}, []string{"result"}),
	}
	reg.MustRegister(newCoreCollector(stats)) // dataset_rows, dataset_bytes, dataset_bytes_per_row, overlay_rows, view_swaps_total
	f.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "snapshot_age_seconds", Help: "Age of the last written or loaded snapshot; 0 until there is one.",
	}, func() float64 {
		at := r.snapshotAt.Load()
		if at == 0 {
			return 0
		}
		return max(time.Since(time.Unix(0, at)).Seconds(), 0)
	})
	r.init(topic)
	return r
}

// init создаёт нулевые серии для значений label, перечисленных в контракте.
func (r *Registry) init(topic string) {
	for _, route := range []string{ports.RouteHealth, ports.RouteMetrics, ports.RouteKeys, ports.RouteBatch, ports.RouteState} {
		r.HTTPRequests.WithLabelValues(route, "200")
		r.HTTPDuration.WithLabelValues(route)
	}
	for _, status := range []string{"400", "503"} {
		r.HTTPRequests.WithLabelValues(ports.RouteBatch, status)
		r.HTTPRequests.WithLabelValues(ports.RouteState, status)
	}
	r.HTTPRequests.WithLabelValues(ports.RouteState, "404")
	r.HTTPRequests.WithLabelValues(ports.RouteHealth, "503")
	for _, s := range []string{"present", "absent", "unparsed", "not_found"} {
		r.BatchCells.WithLabelValues(s)
	}
	for _, k := range catalog.Keys() {
		for _, s := range []catalog.Status{catalog.Present, catalog.Absent, catalog.Unparsed} {
			r.NormalizeCells.WithLabelValues(k.Name, s.String())
		}
	}
	for _, res := range []string{"applied", "duplicate", "stale", "error"} {
		r.ConsumerEvents.WithLabelValues(topic, res)
	}
	for _, reason := range []string{"invalid_json", "schema_violation", "unknown_schema_version"} {
		r.ConsumerDLQs.WithLabelValues(topic, reason)
	}
	r.ConsumerRetries.WithLabelValues(topic)
	for _, res := range []string{"ok", "crc_mismatch", "schema_mismatch", "missing"} {
		r.SnapshotLoads.WithLabelValues(res)
	}
}

var _ ports.Metrics = (*Registry)(nil)

// Handler возвращает обработчик GET /metrics.
func (r *Registry) Handler() http.Handler { return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{}) }

// ObserveHTTP учитывает ответ HTTP по шаблону пути и коду.
func (r *Registry) ObserveHTTP(route string, status int, d time.Duration) {
	r.HTTPRequests.WithLabelValues(route, strconv.Itoa(status)).Inc()
	r.HTTPDuration.WithLabelValues(route).Observe(d.Seconds())
}

// ObserveBatch учитывает ответ батча.
func (r *Registry) ObserveBatch(articles, bytes int, cells ports.BatchCells) {
	r.BatchArticles.Observe(float64(articles))
	r.BatchResponseBytes.Observe(float64(bytes))
	r.BatchCells.WithLabelValues("present").Add(float64(cells.Present))
	r.BatchCells.WithLabelValues("absent").Add(float64(cells.Absent))
	r.BatchCells.WithLabelValues("unparsed").Add(float64(cells.Unparsed))
	r.BatchCells.WithLabelValues("not_found").Add(float64(cells.NotFound))
}

// ConsumerEvent учитывает исход обработки сообщения.
func (r *Registry) ConsumerEvent(topic, result string) {
	r.ConsumerEvents.WithLabelValues(topic, result).Inc()
}

// ObserveFreshness measures applied live events, not duplicate/stale events or bootstrap.
func (r *Registry) ObserveFreshness(d time.Duration) {
	r.Freshness.Observe(max(d.Seconds(), 0))
}

// ConsumerDLQ учитывает конверт, подтверждённый брокером в DLQ.
func (r *Registry) ConsumerDLQ(topic, reason string) {
	r.ConsumerDLQs.WithLabelValues(topic, reason).Inc()
}

// ConsumerRetry учитывает повтор транзиентной операции брокера.
func (r *Registry) ConsumerRetry(topic string) { r.ConsumerRetries.WithLabelValues(topic).Inc() }

// SnapshotLoad учитывает попытку загрузки версии снапшота.
func (r *Registry) SnapshotLoad(result ports.AttemptResult) {
	r.SnapshotLoads.WithLabelValues(string(result)).Inc()
}

// ObserveSnapshotDuration учитывает длительность записи версии снапшота.
func (r *Registry) ObserveSnapshotDuration(d time.Duration) { r.SnapshotDuration.Observe(d.Seconds()) }

// ObserveNormalized учитывает ячейки нормализованной карточки.
func (r *Registry) ObserveNormalized(cells []catalog.Cell) {
	for i, k := range catalog.Keys() {
		r.NormalizeCells.WithLabelValues(k.Name, cells[i].Status.String()).Inc()
	}
}

// SetLag выставляет отставание консьюмера по партиции.
func (r *Registry) SetLag(topic string, partition int, lag int64) {
	r.ConsumerLag.WithLabelValues(topic, strconv.Itoa(partition)).Set(float64(lag))
}

// SetSnapshot запоминает версию и время последнего снапшота.
func (r *Registry) SetSnapshot(version int64, at time.Time) {
	r.SnapshotVersion.Set(float64(version))
	r.snapshotAt.Store(at.UnixNano())
}
