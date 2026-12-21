package contract

import (
	"context"
	"fmt"

	"example.com/card-attrs/internal/dataset"
)

// Сценарий 7 normalize_units, этап 2: единицы, запятая и дробь в целом ключе;
// на чистом окружении сумма normalize_cells_total по ключу равна 1000.
func s07NormalizeUnits(ctx context.Context, e *Env) error {
	articles := seq(30000005, 4)
	keys := []string{dataset.KeyItems, dataset.KeyWeight}
	d, err := e.batch(ctx, articles, keys)
	if err != nil {
		return err
	}
	if err := expectRows(d, e.want(articles), keys); err != nil {
		return err
	}
	if !e.clean || e.published {
		e.printf("      7 normalize_units: сумма normalize_cells_total не проверена, окружение уже получало события\n")
		return nil
	}
	m, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	for _, k := range catalogKeys {
		if got := m.Sum("normalize_cells_total", "key", k); got != dataset.Rows {
			return fmt.Errorf("сумма normalize_cells_total{key=%q} по статусам равна %v, после бутстрапа ожидалось %d", k, got, dataset.Rows)
		}
	}
	return nil
}
