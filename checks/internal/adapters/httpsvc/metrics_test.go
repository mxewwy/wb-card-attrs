package httpsvc

import "testing"

func TestParse(t *testing.T) {
	m := Parse("# HELP x\nbatch_cells_total{status=\"present\"} 32\nbatch_articles_count 3\nhttp_requests_total{route=\"/v1/attrs/batch\",status=\"200\"} 5\nhttp_requests_total{status=\"400\",route=\"/v1/attrs/batch\"} 7\nodd{label=\"a}b\"} 1\nbroken{x=\"1\" 2\n")
	if m.Sum("batch_cells_total", "status", "present") != 32 || m.Sum("batch_articles_count") != 3 || m.Sum("batch_articles") != 0 {
		t.Fatalf("%v", m)
	}
	if m.Sum("http_requests_total", "route", "/v1/attrs/batch") != 12 || m.Sum("http_requests_total", "route", "/v1/attrs/batch", "status", "400") != 7 {
		t.Fatalf("%v", m)
	}
	if !m.Has("odd", "label", "a}b") || m.Has("broken") {
		t.Fatalf("%v", m)
	}
}
