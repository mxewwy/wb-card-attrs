package contract

import (
	"context"
	"fmt"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
)

// Порог для ответа на 100 артикулов без сжатия.
const responseBytesMax = 4096

// Сценарий 19 response_size, этап 2, факультативный: размер ответа на 100
// артикулов без Content-Encoding и гистограмма batch_response_bytes.
func s19ResponseSize(ctx context.Context, e *Env) error {
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	articles := seq(30000101, 100)
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	if ce := d.Raw.Header["Content-Encoding"]; ce != "" {
		return fmt.Errorf("ответ с Content-Encoding: %s, запрос был без Accept-Encoding", ce)
	}
	size := len(d.Raw.Body)
	e.printf("     19 response_size: %d байт на 100 артикулов, порог %d\n", size, responseBytesMax)
	if size > responseBytesMax {
		return fmt.Errorf("длина тела %d байт, порог %d", size, responseBytesMax)
	}
	if err := expectRows(d, e.want(articles), nil); err != nil {
		return err
	}
	return e.expectDeltas(ctx, m0, 5*time.Second, metrics.Inc(1, "batch_response_bytes_count"), metrics.Inc(float64(size), "batch_response_bytes_sum"))
}
