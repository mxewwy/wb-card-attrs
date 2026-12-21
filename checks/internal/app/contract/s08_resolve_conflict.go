package contract

import (
	"context"
	"fmt"
)

// Сценарий 8 resolve_conflict, этап 2: правило конфликта источников по
// варианту кейса.
func s08ResolveConflict(ctx context.Context, e *Env) error {
	articles := seq(30000009, 4)
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	if err := expectRows(d, e.want(articles), nil); err != nil {
		return fmt.Errorf("%w (вариант %d: specs важнее spec_groups у %s)", err, e.Variant.ID, e.Variant.Override)
	}
	return nil
}
