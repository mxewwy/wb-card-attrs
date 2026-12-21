package contract

import (
	"context"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 13 event_applied, этап 3: события меняют существующую карточку,
// стирают характеристики и добавляют новый артикул.
func s13EventApplied(ctx context.Context, e *Env) error {
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	m1, ev1 := cardEvent(30000301, 2, dataset.BuildCard("Турция", "9 шт", "7.5 кг", "RU-D-TEST-13"))
	m2, _ := cardEvent(30000302, 2, dataset.ForeignCard())
	m3, _ := cardEvent(31000001, 7, dataset.RegularCard(31000001, ""))
	want := []ports.Cells{
		{dataset.KeyCountry: ports.Present("Турция"), dataset.KeyItems: ports.Present(9), dataset.KeyWeight: ports.Present(7.5), dataset.KeyCert: ports.Present("RU-D-TEST-13")},
		{dataset.KeyCountry: ports.Absent, dataset.KeyItems: ports.Absent, dataset.KeyWeight: ports.Absent, dataset.KeyCert: ports.Absent},
		regularCells(31000001),
	}
	articles := []int64{30000301, 30000302, 31000001}
	versions := []int{2, 2, 7}
	for i, m := range []ports.Message{m1, m2, m3} {
		if _, err := e.publish(ctx, m); err != nil {
			return err
		}
		if articles[i] == 31000001 {
			// Модель меняется по опубликованному событию, а не по исходу
			// ожидания: событие применится и после таймаута, а следующие
			// сценарии сверяют dataset_rows с моделью.
			e.rows++
		}
		if err := e.waitVersion(ctx, articles[i], versions[i], applyTimeout); err != nil {
			return err
		}
	}
	for i, a := range articles {
		updated := ""
		if i == 0 {
			updated = ev1.OccurredAt
		}
		if _, err := e.expectState(ctx, a, versions[i], want[i], updated); err != nil {
			return err
		}
	}
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	if err := expectRows(d, want, nil); err != nil {
		return err
	}
	deltas := append(eventDeltas(3, 0, 0, 0), metrics.Inc(1, "dataset_rows"), metrics.Delta{Name: "view_swaps_total", Want: 1, AtLeast: true})
	for _, k := range catalogKeys {
		deltas = append(deltas, metrics.Inc(3, "normalize_cells_total", "key", k))
	}
	return e.expectDeltas(ctx, m0, 5*time.Second, deltas...)
}
