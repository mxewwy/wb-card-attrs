package httpsvc

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Двойник HTTP API сервиса: /health, /metrics, состояние артикула, батч и тело ошибки.
func TestClient(t *testing.T) {
	metricsCode := 200
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			w.WriteHeader(metricsCode)
			_, _ = io.WriteString(w, "dataset_rows 1000\n")
		case "/health":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"status":"loading","consumer":{"lag":0},"kafka":"up"}`)
		case "/v1/articles/30000301/state":
			_, _ = io.WriteString(w, `{"article":30000301,"version":1,"updated_at":"2026-01-01T00:00:00Z","source":"base","cells":{"country":{"status":"present","value":"Китай"}}}`)
		case "/v1/articles/39000001/state":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":{"code":"not_found","message":"нет"}}`)
		case "/v1/articles/39000002/state":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":{"code":"other"}}`)
		case "/v1/attrs/batch":
			b, _ := io.ReadAll(r.Body)
			if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Request-Id") != "check-1" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"code":"validation_error","details":[{},{}]}}`)
				return
			}
			w.Header().Set("X-Request-Id", "check-1")
			if strings.Contains(string(b), `"keys"`) {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = io.WriteString(w, `{"articles":[39000001],"not_found":[0],"cols":{"country":{"enc":"dict","dict":[],"idx":[-1]}}}`)
		}
	}))
	defer srv.Close()
	c := New(srv.URL+"/", srv.Client())
	st, h, err := c.Health(t.Context())
	if err != nil || st != 503 || h.Status != "loading" || h.Consumer == nil || *h.Consumer.Lag != 0 || h.Snapshot != nil {
		t.Fatalf("health: %d %+v %v", st, h, err)
	}
	if m, err := c.Metrics(t.Context()); err != nil || m.Sum("dataset_rows") != 1000 {
		t.Fatalf("метрики: %v %v", m, err)
	}
	metricsCode = 500
	if _, err := c.Metrics(t.Context()); err == nil || err.Error() != "метрики: код 500" {
		t.Fatalf("метрики с кодом 500: %v", err)
	}
	s, found, err := c.State(t.Context(), 30000301)
	if err != nil || !found || s.Version != 1 || s.Cells["country"].Value != "Китай" {
		t.Fatalf("state: %+v %v %v", s, found, err)
	}
	if _, found, err := c.State(t.Context(), 39000001); err != nil || found {
		t.Fatalf("404 not_found: %v %v", found, err)
	}
	if _, _, err := c.State(t.Context(), 39000002); err == nil || err.Error() != `состояние 39000002: 404 с кодом "other", ожидался not_found` {
		t.Fatalf("404 с другим кодом: %v", err)
	}
	r, err := c.Post(t.Context(), "/v1/attrs/batch", `{"articles":[1]}`, nil)
	if code, details := c.ErrorCode(r.Body); err != nil || r.Status != 400 || code != "validation_error" || details != 2 {
		t.Fatalf("ошибка API: %d %s %d %v", r.Status, code, details, err)
	}
	r, err = c.Post(t.Context(), "/v1/attrs/batch", map[string]any{"articles": []int64{1}}, map[string]string{"X-Request-Id": "check-1"})
	if err != nil || r.Status != 200 || r.Header["X-Request-Id"] != "check-1" || r.Elapsed <= 0 {
		t.Fatalf("заголовки ответа: %+v %v", r, err)
	}
}
