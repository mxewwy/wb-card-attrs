package contract

import (
	"context"
	"fmt"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
)

// Артикулы сценария 4 в порядке запроса.
var scenario4Articles = []int64{30000105, 30000101, 30000110, 30000103, 30000102, 30000109, 30000104, 30000108, 30000107, 30000106}

// Сценарий 4 batch_ok, этап 2: батч по умолчанию из 10 обычных карточек.
func s04BatchOK(ctx context.Context, e *Env) error {
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	d, err := e.batch(ctx, scenario4Articles, nil)
	if err != nil {
		return err
	}
	if ct := d.Raw.Header["Content-Type"]; !strings.HasPrefix(ct, "application/json") {
		return fmt.Errorf("Content-Type %q, ожидался application/json", ct)
	}
	if len(d.NotFound) != 0 {
		return fmt.Errorf("not_found %v, ожидался пустой", d.NotFound)
	}
	if err := expectRows(d, e.want(scenario4Articles), nil); err != nil {
		return err
	}
	return e.expectDeltas(ctx, m0, 5*time.Second, append(cellDeltas(32, 8, 0, 0),
		metrics.Inc(1, "batch_articles_count"), metrics.Inc(10, "batch_articles_sum"))...)
}
