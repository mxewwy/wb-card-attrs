package contract

import (
	"context"
	"fmt"
	"strings"
)

// Порог из контракта, раздел 6, сценарий 20.
const bytesPerRowMax = 64

// Сценарий 20 footprint, этап 2, факультативный: dataset_rows по модели
// скрипта, байты по колонкам и байт на строку.
func s20Footprint(ctx context.Context, e *Env) error {
	m, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if rows := m.Sum("dataset_rows"); int(rows) != e.rows {
		return fmt.Errorf("dataset_rows равен %v, в модели скрипта %d", rows, e.rows)
	}
	var parts []string
	for _, c := range append([]string{"index", "version", "status"}, catalogKeys...) {
		v := m.Sum("dataset_bytes", "column", c)
		if !m.Has("dataset_bytes", "column", c) || v <= 0 {
			return fmt.Errorf("dataset_bytes{column=%q} равен %v, ожидалось больше 0", c, v)
		}
		parts = append(parts, fmt.Sprintf("%s %g", c, v))
	}
	bpr := m.Sum("dataset_bytes_per_row")
	e.printf("     20 footprint: %.1f байт на строку, порог %d; dataset_bytes: %s\n", bpr, bytesPerRowMax, strings.Join(parts, ", "))
	if bpr <= 0 || bpr > bytesPerRowMax {
		return fmt.Errorf("dataset_bytes_per_row равен %v, ожидалось больше 0 и не больше %d", bpr, bytesPerRowMax)
	}
	return nil
}
