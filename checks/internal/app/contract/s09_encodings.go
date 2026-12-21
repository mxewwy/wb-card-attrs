package contract

import (
	"context"
	"fmt"
	"slices"
)

// Сценарий 9 encodings, этап 2: инварианты формы колонок (их проверяет
// раскодирование батча) и совпадение батча с состоянием каждого артикула.
func s09Encodings(ctx context.Context, e *Env) error {
	articles := append(seq(30000101, 15), 30000001, 30000003, 30000004, 39000001, 30000002)
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	if !slices.Equal(d.NotFound, []int{18}) {
		return fmt.Errorf("not_found %v, ожидалось [18]", d.NotFound)
	}
	if err := expectRows(d, e.want(articles), nil); err != nil {
		return err
	}
	for p, a := range articles {
		st, found, err := e.Svc.State(ctx, a)
		if err != nil {
			return err
		}
		if a == 39000001 {
			if found {
				return fmt.Errorf("состояние %d: ожидался 404", a)
			}
			continue
		}
		if !found {
			return fmt.Errorf("состояние %d: 404, артикул есть в датасете", a)
		}
		sc, err := stateCells(st)
		if err != nil {
			return err
		}
		if !sc.Equal(d.Rows[p], catalogKeys) {
			return fmt.Errorf("артикул %d: ячейки батча %v не совпадают с состоянием %v", a, d.Rows[p], sc)
		}
	}
	return nil
}
