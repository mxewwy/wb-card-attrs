package metrics

import (
	"testing"
	"time"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/ports"
)

// TestZeroSeriesExist: серии с известными label есть с нулём до первого
// события (контракт, раздел 4).
func TestZeroSeriesExist(t *testing.T) {
	r := New("card-events", nil)
	series := [][]string{
		{"http_requests_total", "route", ports.RouteBatch, "status", "200"},
		{"http_requests_total", "route", ports.RouteBatch, "status", "400"},
		{"http_request_duration_seconds_count", "route", ports.RouteBatch},
		{"http_request_duration_seconds_count", "route", ports.RouteState},
		{"batch_articles_count"}, {"batch_articles_sum"},
		{"batch_cells_total", "status", "present"}, {"batch_cells_total", "status", "absent"},
		{"batch_cells_total", "status", "unparsed"}, {"batch_cells_total", "status", "not_found"},
		{"batch_response_bytes_count"}, {"batch_response_bytes_sum"},
		{"dataset_rows"}, {"dataset_bytes_per_row"}, {"overlay_rows"}, {"view_swaps_total"},
		{"consumer_events_total", "topic", "card-events", "result", "applied"},
		{"consumer_events_total", "topic", "card-events", "result", "duplicate"},
		{"consumer_events_total", "topic", "card-events", "result", "stale"},
		{"consumer_events_total", "topic", "card-events", "result", "error"},
		{"consumer_dlq_total", "topic", "card-events", "reason", "invalid_json"},
		{"consumer_dlq_total", "topic", "card-events", "reason", "schema_violation"},
		{"consumer_dlq_total", "topic", "card-events", "reason", "unknown_schema_version"},
		{"consumer_retries_total", "topic", "card-events"},
		{"snapshot_version"}, {"snapshot_age_seconds"}, {"snapshot_duration_seconds_count"},
		{"snapshot_load_total", "result", "ok"}, {"snapshot_load_total", "result", "crc_mismatch"},
		{"snapshot_load_total", "result", "schema_mismatch"}, {"snapshot_load_total", "result", "missing"},
	}
	for _, k := range catalog.Keys() {
		for _, s := range []string{"present", "absent", "unparsed"} {
			series = append(series, []string{"normalize_cells_total", "key", k.Name, "status", s})
		}
	}
	for _, s := range series {
		v, ok := r.Value(s[0], s[1:]...)
		if !ok || v != 0 {
			t.Errorf("серия %v: значение %v, существует %v; ожидался ноль", s, v, ok)
		}
	}
	if _, ok := r.Value("no_such_metric"); ok {
		t.Error("несуществующая метрика найдена")
	}
	if _, ok := r.Value("batch_cells_total", "status", "other"); ok {
		t.Error("несуществующая серия найдена")
	}
}

func TestHelpers(t *testing.T) {
	r := New("card-events", nil)
	r.ObserveNormalized([]catalog.Cell{{Status: catalog.Present}, {Status: catalog.Unparsed}, {}, {}})
	for series, want := range map[[2]string]float64{
		{"country", "present"}: 1, {"items_in_pack", "unparsed"}: 1, {"weight_kg", "absent"}: 1, {"certificate_code", "absent"}: 1, {"country", "absent"}: 0,
	} {
		if v, _ := r.Value("normalize_cells_total", "key", series[0], "status", series[1]); v != want {
			t.Errorf("normalize_cells_total%v = %v, ожидалось %v", series, v, want)
		}
	}

	r.SetLag("card-events", 2, 17)
	if v, ok := r.Value("consumer_lag", "topic", "card-events", "partition", "2"); !ok || v != 17 {
		t.Errorf("consumer_lag = %v, %v", v, ok)
	}

	r.SetSnapshot(7, time.Now().Add(-3*time.Second))
	if v, _ := r.Value("snapshot_version"); v != 7 {
		t.Errorf("snapshot_version = %v", v)
	}
	if v, _ := r.Value("snapshot_age_seconds"); v < 3 || v > 60 {
		t.Errorf("snapshot_age_seconds = %v", v)
	}
	r.SetSnapshot(8, time.Now().Add(time.Hour))
	if v, _ := r.Value("snapshot_age_seconds"); v != 0 {
		t.Errorf("snapshot_age_seconds при часах, ушедших назад: %v", v)
	}

	r.BatchArticles.Observe(10)
	if c, _ := r.Value("batch_articles_count"); c != 1 {
		t.Errorf("batch_articles_count = %v", c)
	}
	if s, _ := r.Value("batch_articles_sum"); s != 10 {
		t.Errorf("batch_articles_sum = %v", s)
	}
}


// TestFreshness records seconds and clamps negative clock skew.
func TestFreshness(t *testing.T) {
	r := New("card-events", nil)
	r.ObserveFreshness(3 * time.Second)
	r.ObserveFreshness(-time.Second)
	if got, ok := r.Value("event_freshness_seconds_count"); !ok || got != 2 {
		t.Fatalf("freshness count: %v, %v", got, ok)
	}
	if got, ok := r.Value("event_freshness_seconds_sum"); !ok || got != 3 {
		t.Fatalf("freshness sum: %v, %v", got, ok)
	}
}
