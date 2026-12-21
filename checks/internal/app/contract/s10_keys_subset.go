package contract

import (
	"context"
	"fmt"
	"time"

	"example.com/card-attrs/internal/dataset"
)

// Сценарий 10 keys_subset, этап 2: батч с подмножеством ключей и с пустым keys.
func s10KeysSubset(ctx context.Context, e *Env) error {
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	keys := []string{dataset.KeyWeight, dataset.KeyCountry}
	d, err := e.batch(ctx, scenario4Articles, keys)
	if err != nil {
		return err
	}
	if err := expectRows(d, e.want(scenario4Articles), keys); err != nil {
		return err
	}
	d, err = e.batch(ctx, scenario4Articles, []string{})
	if err != nil {
		return fmt.Errorf("батч с keys: []: %w", err)
	}
	if err := expectRows(d, e.want(scenario4Articles), nil); err != nil {
		return err
	}
	return e.expectDeltas(ctx, m0, 5*time.Second, cellDeltas(52, 8, 0, 0)...)
}
