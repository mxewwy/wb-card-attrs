package contract

import (
	"context"
	"time"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 15 stale_ignored, этап 3: события с версией ниже известной
// отбрасываются, в том числе внутри одной пачки.
func s15StaleIgnored(ctx context.Context, e *Env) error {
	const a, b = 30000321, 30000322
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if _, err := e.publishWeight(ctx, a, 5, 5); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, a, 5, applyTimeout); err != nil {
		return err
	}
	var msgs []ports.Message
	for _, x := range []struct {
		article int64
		version int
	}{{a, 3}, {a, 4}, {b, 3}, {b, 2}} {
		m, _ := cardEvent(x.article, x.version, dataset.WeightCard(x.article, float64(x.version)))
		msgs = append(msgs, m)
	}
	if _, err := e.publish(ctx, msgs...); err != nil {
		return err
	}
	if err := e.expectDeltas(ctx, m0, 5*time.Second, eventDeltas(2, 0, 3, 0)...); err != nil {
		return err
	}
	if _, err := e.expectState(ctx, a, 5, weightCells(a, 5), ""); err != nil {
		return err
	}
	_, err = e.expectState(ctx, b, 3, weightCells(b, 3), "")
	return err
}
