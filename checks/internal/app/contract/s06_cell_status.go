package contract

import (
	"context"
	"time"

	"example.com/card-attrs/internal/dataset"
)

// Сценарий 6 cell_status, этап 2: законный ноль, пустая строка, ABSENT и
// UNPARSED в батче и в состоянии артикула.
func s06CellStatus(ctx context.Context, e *Env) error {
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	articles := seq(30000001, 4)
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	want := e.want(articles)
	if err := expectRows(d, want, nil); err != nil {
		return err
	}
	if err := e.expectDeltas(ctx, m0, 5*time.Second, cellDeltas(7, 5, 4, 0)...); err != nil {
		return err
	}
	for i, a := range articles {
		if _, err := e.expectState(ctx, a, 1, want[i], dataset.BootstrapTime); err != nil {
			return err
		}
	}
	return nil
}
