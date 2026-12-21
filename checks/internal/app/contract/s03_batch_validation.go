package contract

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 3 batch_validation, этап 2: 11 неверных запросов батча получают
// 400 с кодом ошибки, двенадцатый ровно из batch_max артикулов проходит.
func s03BatchValidation(ctx context.Context, e *Env) error {
	ints := func(a []int64) string {
		b, _ := json.Marshal(a)
		return string(b)
	}
	keys21 := make([]string, 21)
	for i := range keys21 {
		keys21[i] = catalogKeys[i%len(catalogKeys)]
	}
	k21, _ := json.Marshal(keys21)
	cases := []struct{ body, code string }{
		{`{"articles": [30000101,`, "validation_error"},
		{`{"articles": []}`, "empty_batch"},
		{`{"keys": ["country"]}`, "empty_batch"},
		{`{"articles": ` + ints(seq(dataset.FirstArticle, e.Variant.BatchMax+1)) + `}`, "too_large"},
		{`{"articles": [30000101, 30000102, 30000101]}`, "validation_error"},
		{`{"articles": ["30000101"]}`, "validation_error"},
		{`{"articles": [30000101.5]}`, "validation_error"},
		{`{"articles": [0]}`, "validation_error"},
		{`{"articles": [30000101], "keys": ["country", "color"]}`, "validation_error"},
		{`{"articles": [30000101], "keys": ` + string(k21) + `}`, "validation_error"},
		{`{"articles": [30000101], "keys": ["country", "country"]}`, "validation_error"},
	}
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	for i, c := range cases {
		r, err := e.Svc.Post(ctx, ports.BatchRoute, c.body, nil)
		if err != nil {
			return err
		}
		code, details := e.Svc.ErrorCode(r.Body)
		if r.Status != 400 || code != c.code {
			return fmt.Errorf("запрос (%d) %.60s: код %d %q, ожидался 400 %q", i+1, c.body, r.Status, code, c.code)
		}
		if code == "validation_error" && details == 0 {
			return fmt.Errorf("запрос (%d) %.60s: validation_error без details", i+1, c.body)
		}
	}
	rejected := append(cellDeltas(0, 0, 0, 0),
		metrics.Inc(11, "http_requests_total", "route", ports.BatchRoute, "status", "400"),
		metrics.Inc(0, "http_requests_total", "route", ports.BatchRoute, "status", "200"))
	if err := e.expectDeltas(ctx, m0, 5*time.Second, rejected...); err != nil {
		return fmt.Errorf("после запросов (1)-(11): %w", err)
	}
	d, err := e.batch(ctx, seq(dataset.FirstArticle, e.Variant.BatchMax), nil)
	if err != nil {
		return fmt.Errorf("запрос (12) ровно из batch_max = %d артикулов: %w", e.Variant.BatchMax, err)
	}
	if len(d.Articles) != e.Variant.BatchMax || len(d.Rows) != e.Variant.BatchMax {
		return fmt.Errorf("запрос (12): длина articles %d, ожидалось %d", len(d.Articles), e.Variant.BatchMax)
	}
	return e.expectDeltas(ctx, m0, 5*time.Second,
		metrics.Inc(11, "http_requests_total", "route", ports.BatchRoute, "status", "400"),
		metrics.Inc(1, "http_requests_total", "route", ports.BatchRoute, "status", "200"),
		metrics.Inc(12, "http_request_duration_seconds_count", "route", ports.BatchRoute))
}
