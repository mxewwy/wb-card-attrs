package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"example.com/card-attrs/gateway/internal/ports"
)

// StatsFunc запрашивает у ядра метрики датасета.
type StatsFunc func(ctx context.Context) (ports.Stats, error)

// scrapeTimeout ограничивает вызов Stats за один scrape: зависшее ядро не
// должно задерживать ответ /metrics.
const scrapeTimeout = 500 * time.Millisecond

// coreCollector на каждый scrape вызывает Stats ядра. Если ядро не ответило,
// отдаются значения последнего успешного ответа, до первого ответа нули, а
// серий dataset_bytes нет.
type coreCollector struct {
	fetch StatsFunc // nil: метрики датасета нулевые
	mu    sync.Mutex
	last  ports.Stats

	rows, bytes, perRow, overlay, swaps *prometheus.Desc
}

func newCoreCollector(fetch StatsFunc) *coreCollector {
	return &coreCollector{
		fetch:   fetch,
		rows:    prometheus.NewDesc("dataset_rows", "Articles visible to readers.", nil, nil),
		bytes:   prometheus.NewDesc("dataset_bytes", "Bytes of the base by column.", []string{"column"}, nil),
		perRow:  prometheus.NewDesc("dataset_bytes_per_row", "Sum of dataset_bytes divided by the number of base rows.", nil, nil),
		overlay: prometheus.NewDesc("overlay_rows", "Rows in the overlay.", nil, nil),
		swaps:   prometheus.NewDesc("view_swaps_total", "Publications of a new {base, overlay} view.", nil, nil),
	}
}

func (c *coreCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.rows
	ch <- c.bytes
	ch <- c.perRow
	ch <- c.overlay
	ch <- c.swaps
}

func (c *coreCollector) Collect(ch chan<- prometheus.Metric) {
	if c.fetch != nil {
		ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
		st, err := c.fetch(ctx)
		cancel()
		if err == nil {
			c.mu.Lock()
			c.last = st
			c.mu.Unlock()
		}
	}
	c.mu.Lock()
	st := c.last
	c.mu.Unlock()
	ch <- prometheus.MustNewConstMetric(c.rows, prometheus.GaugeValue, float64(st.DatasetRows))
	ch <- prometheus.MustNewConstMetric(c.overlay, prometheus.GaugeValue, float64(st.OverlayRows))
	ch <- prometheus.MustNewConstMetric(c.swaps, prometheus.CounterValue, float64(st.ViewSwapsTotal))
	total := int64(0)
	for _, cb := range st.ColumnBytes {
		total += cb.Bytes
		ch <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(cb.Bytes), cb.Column)
	}
	perRow := 0.0
	if st.BaseRows > 0 {
		perRow = float64(total) / float64(st.BaseRows)
	}
	ch <- prometheus.MustNewConstMetric(c.perRow, prometheus.GaugeValue, perRow)
}
