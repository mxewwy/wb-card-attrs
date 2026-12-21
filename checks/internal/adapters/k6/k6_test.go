package k6

import "testing"

func TestParseSummary(t *testing.T) {
	s, err := ParseSummary([]byte(`{"metrics":{"http_req_duration":{"p(95)":3.5,"thresholds":{"p(95)<20":false}},"http_req_failed":{"value":0.001},"http_reqs":{"count":6000,"rate":200}}}`))
	if err != nil || s.P95 != 3.5 || s.Failed != 0.001 || s.Requests != 6000 {
		t.Fatalf("%+v %v", s, err)
	}
	if _, err := ParseSummary([]byte(`{`)); err == nil {
		t.Fatal("отчёт не JSON")
	}
	if (Runner{}).Available() {
		t.Fatal("без сценария k6 недоступен")
	}
}
