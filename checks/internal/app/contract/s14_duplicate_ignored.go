package contract

import (
	"context"
	"time"

	"example.com/card-attrs/internal/dataset"
)

// Сценарий 14 duplicate_ignored, этап 3: повтор сообщения и та же версия с
// новым event_id не меняют артикул.
func s14DuplicateIgnored(ctx context.Context, e *Env) error {
	const a = 30000311
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	first, ev := cardEvent(a, 2, dataset.WeightCard(a, 4))
	if _, err := e.publish(ctx, first); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, a, 2, applyTimeout); err != nil {
		return err
	}
	// То же сообщение байт в байт, затем та же версия с новым event_id и другими данными
	other, _ := cardEvent(a, 2, dataset.WeightCard(a, 9), occurred(eventTime(time.Second)))
	if _, err := e.publish(ctx, first, other); err != nil {
		return err
	}
	if err := e.expectDeltas(ctx, m0, 5*time.Second, eventDeltas(1, 2, 0, 0)...); err != nil {
		return err
	}
	_, err = e.expectState(ctx, a, 2, weightCells(a, 4), ev.OccurredAt)
	return err
}
