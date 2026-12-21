package contract

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// Сценарий 5 not_found, этап 2: отсутствующие артикулы получают филлер и
// попадают в not_found.
func s05NotFound(ctx context.Context, e *Env) error {
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	articles := []int64{30000101, 39000001, 30000102, 39000002, 30000103}
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	if !slices.Equal(d.NotFound, []int{1, 3}) {
		return fmt.Errorf("not_found %v, ожидалось [1 3]", d.NotFound)
	}
	if err := expectRows(d, e.want(articles), nil); err != nil {
		return err
	}
	d, err = e.batch(ctx, []int64{39000001}, nil)
	if err != nil {
		return fmt.Errorf("батч из одного отсутствующего артикула: %w", err)
	}
	if !slices.Equal(d.NotFound, []int{0}) {
		return fmt.Errorf("второй батч: not_found %v, ожидалось [0]", d.NotFound)
	}
	return e.expectDeltas(ctx, m0, 5*time.Second, cellDeltas(9, 3, 0, 12)...)
}
