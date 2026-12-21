package contract

import (
	"context"
	"fmt"
	"time"

	"example.com/card-attrs/checks/internal/ports"
)

// Сценарий 12 request_id, этап 2: X-Request-Id возвращается в ответе и
// попадает в запись лога event: batch.
func s12RequestID(ctx context.Context, e *Env) error {
	body := map[string]any{"articles": []int64{30000101}}
	r, err := e.Svc.Post(ctx, ports.BatchRoute, body, map[string]string{"X-Request-Id": "check-123"})
	if err != nil {
		return fmt.Errorf("батч с X-Request-Id: check-123: %w", err)
	}
	if r.Status != 200 || r.Header["X-Request-Id"] != "check-123" {
		return fmt.Errorf("батч с X-Request-Id: check-123: код %d, заголовок ответа %q", r.Status, r.Header["X-Request-Id"])
	}
	r, err = e.Svc.Post(ctx, ports.BatchRoute, body, nil)
	if err != nil {
		return fmt.Errorf("батч без X-Request-Id: %w", err)
	}
	if r.Status != 200 || r.Header["X-Request-Id"] == "" {
		return fmt.Errorf("батч без X-Request-Id: код %d, сгенерированный заголовок %q", r.Status, r.Header["X-Request-Id"])
	}
	var missing string
	err = e.waitLog(ctx, 5*time.Second, "batch", func(rec map[string]any) bool {
		if rec["request_id"] != "check-123" {
			return false
		}
		missing = ""
		for _, f := range []string{"ts", "level", "msg", "articles", "keys", "not_found", "status", "bytes", "duration_ms"} {
			if _, ok := rec[f]; !ok {
				missing = f
				return false
			}
		}
		return true
	})
	if err != nil && missing != "" {
		return fmt.Errorf("в записи лога event: batch с request_id: check-123 нет обязательного поля %s", missing)
	}
	if err != nil {
		return fmt.Errorf("в логе контейнера app за 5 секунд нет записи с event: batch и request_id: check-123: %w", err)
	}
	return nil
}
