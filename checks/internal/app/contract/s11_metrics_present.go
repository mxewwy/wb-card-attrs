package contract

import (
	"context"
	"fmt"
	"regexp"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
)

// Значения label route по контракту, раздел 4.
var httpRoutes = []string{"/health", "/metrics", "/v1/keys", ports.BatchRoute, "/v1/articles/{article}/state"}

// Сценарий 11 metrics_present, этап 2 и 3: все метрики с обязательными label;
// в прогоне этапа 2 без overlay_rows и следующих.
func s11MetricsPresent(ctx context.Context, e *Env) error {
	m, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	type req struct {
		name   string
		labels []string // пары label, значение; пустое значение означает "label есть"
	}
	var reqs []req
	add := func(name string, labels ...string) { reqs = append(reqs, req{name, labels}) }
	hist := func(name string, labels ...string) {
		for _, suffix := range []string{"_bucket", "_sum", "_count"} {
			add(name+suffix, labels...)
		}
	}
	// Серии route существуют с момента готовности; статусы 200 и 400 батча
	// нужны правилу прироста в сценариях 3 и 4.
	for _, route := range httpRoutes {
		add("http_requests_total", "route", route, "status", "")
		hist("http_request_duration_seconds", "route", route)
	}
	for _, status := range []string{"200", "400"} {
		add("http_requests_total", "route", ports.BatchRoute, "status", status)
	}
	hist("batch_articles")
	for _, s := range []string{"present", "absent", "unparsed", "not_found"} {
		add("batch_cells_total", "status", s)
	}
	hist("batch_response_bytes")
	for _, k := range catalogKeys {
		for _, s := range []string{"present", "absent", "unparsed"} {
			add("normalize_cells_total", "key", k, "status", s)
		}
	}
	add("dataset_rows")
	for _, c := range append([]string{"index", "version", "status"}, catalogKeys...) {
		add("dataset_bytes", "column", c)
	}
	add("dataset_bytes_per_row")
	if e.full() { // метрики от overlay_rows и ниже обязательны с этапа 3
		add("overlay_rows")
		add("view_swaps_total")
		for _, r := range []string{"applied", "duplicate", "stale", "error"} {
			add("consumer_events_total", "topic", ports.TopicUpdated, "result", r)
		}
		for _, r := range []string{"invalid_json", "schema_violation", "unknown_schema_version"} {
			add("consumer_dlq_total", "topic", ports.TopicUpdated, "reason", r)
		}
		add("consumer_retries_total", "topic", ports.TopicUpdated)
		for p := range ports.TopicPartitions {
			add("consumer_lag", "topic", ports.TopicUpdated, "partition", fmt.Sprint(p))
		}
		add("snapshot_version")
		add("snapshot_age_seconds")
		hist("snapshot_duration_seconds")
		for _, r := range []string{"ok", "crc_mismatch", "schema_mismatch", "missing"} {
			add("snapshot_load_total", "result", r)
		}
	}
	for _, r := range reqs {
		if !m.HasLabels(r.name, r.labels...) {
			return fmt.Errorf("метрика %v не найдена", metrics.Delta{Name: r.name, Labels: r.labels})
		}
	}
	withArticle := regexp.MustCompile(`/v1/articles/\d`)
	for _, s := range m {
		if route, ok := s.Labels["route"]; ok && withArticle.MatchString(route) {
			return fmt.Errorf("в label route конкретный артикул: %s{route=%q}; ожидался шаблон пути", s.Name, route)
		}
	}
	return nil
}
