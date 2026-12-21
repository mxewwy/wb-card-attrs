package httpsvc

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// Двойник HTTP API Toxiproxy: список, создание и удаление toxic на прокси kafka.
func TestToxiproxy(t *testing.T) {
	var mu sync.Mutex
	toxics := map[string]bool{"stale": true}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/proxies/kafka/toxics":
			var list []map[string]string
			for n := range toxics {
				list = append(list, map[string]string{"name": n})
			}
			_ = json.NewEncoder(w).Encode(list)
		case r.Method == http.MethodPost && r.URL.Path == "/proxies/kafka/toxics":
			b, _ := io.ReadAll(r.Body)
			var body struct {
				Name     string  `json:"name"`
				Toxicity float64 `json:"toxicity"`
			}
			_ = json.Unmarshal(b, &body)
			if body.Toxicity != 1 || r.Header.Get("Content-Type") != "application/json" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			toxics[body.Name] = true
		case r.Method == http.MethodDelete:
			name := r.URL.Path[len("/proxies/kafka/toxics/"):]
			if !toxics[name] {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			delete(toxics, name)
		default:
			w.WriteHeader(http.StatusTeapot)
		}
	}))
	defer srv.Close()
	c := &Toxiproxy{URL: srv.URL, HTTP: srv.Client()}
	if err := c.Ready(t.Context()); err != nil || len(toxics) != 0 {
		t.Fatalf("Ready: %v, toxic %v", err, toxics)
	}
	if err := c.Add(t.Context(), "broker_latency", "latency", "downstream", map[string]any{"latency": 1000}); err != nil || !toxics["broker_latency"] {
		t.Fatalf("Add: %v", err)
	}
	if err := c.Delete(t.Context(), "broker_latency"); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(t.Context(), "broker_latency"); err != nil {
		t.Fatalf("отсутствующий toxic не ошибка: %v", err)
	}
	srv.Close()
	if err := c.Ready(t.Context()); err == nil {
		t.Fatal("недоступный Toxiproxy")
	}
}
