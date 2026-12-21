package metrics

import "testing"

func TestSumHas(t *testing.T) {
	m := Metrics{
		{Name: "batch_cells_total", Labels: map[string]string{"status": "present"}, Value: 32},
		{Name: "http_requests_total", Labels: map[string]string{"route": "/v1/attrs/batch", "status": "200"}, Value: 5},
		{Name: "http_requests_total", Labels: map[string]string{"route": "/v1/attrs/batch", "status": "400"}, Value: 7},
	}
	if m.Sum("http_requests_total", "route", "/v1/attrs/batch") != 12 || m.Sum("http_requests_total", "status", "400") != 7 || m.Sum("x") != 0 {
		t.Fatalf("%v", m)
	}
	if !m.Has("batch_cells_total", "status", "present") || m.Has("batch_cells_total", "status", "absent") {
		t.Fatal("Has")
	}
	if !m.HasLabels("http_requests_total", "route", "", "status", "") || m.HasLabels("http_requests_total", "method", "") {
		t.Fatal("HasLabels")
	}
}

func TestCheckDeltas(t *testing.T) {
	before := Metrics{{Name: "a", Value: 1}, {Name: "rows", Value: 1000}}
	last := Metrics{{Name: "a", Value: 4}, {Name: "rows", Value: 999}}
	if err := CheckDeltas(before, last, true, []Delta{Inc(3, "a"), Inc(-1, "rows")}); err != nil {
		t.Fatal(err)
	}
	if err := CheckDeltas(before, last, false, []Delta{Inc(2, "a")}); err != nil {
		t.Fatalf("до финальной проверки достаточно достичь прироста: %v", err)
	}
	err := CheckDeltas(before, last, true, []Delta{Inc(2, "a")})
	if err == nil || err.Error() != "прирост a: получено +3, ожидалось +2" {
		t.Fatalf("прирост больше ожидаемого: %v", err)
	}
	if err := CheckDeltas(before, last, true, []Delta{{Name: "a", Want: 2, AtLeast: true}}); err != nil {
		t.Fatal(err)
	}
	if s := Inc(1, "consumer_events_total", "topic", "card-events", "result", "applied").String(); s != `consumer_events_total{topic="card-events",result="applied"}` {
		t.Fatal(s)
	}
}
