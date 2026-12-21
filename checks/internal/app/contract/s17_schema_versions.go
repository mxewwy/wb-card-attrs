package contract

import (
	"context"
	"fmt"
	"slices"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 17 schema_versions, этап 3: удаление при schema_version 2,
// возвращение удалённого артикула, лишнее поле deleted в schema_version 1 и
// неизвестная версия схемы в DLQ.
func s17SchemaVersions(ctx context.Context, e *Env) error {
	const a, b, c = 30000341, 30000342, 30000343
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	dlq0, err := e.Broker.EndOffsets(ctx, ports.TopicDLQ, 1)
	if err != nil {
		return err
	}
	pub := func(article int64, version int, opts ...evOpt) error {
		_, err := e.publishWeight(ctx, article, version, float64(version), opts...)
		return err
	}
	// 30000341: schema_version 1, затем 2 с deleted: false
	if err := pub(a, 2); err != nil {
		return err
	}
	if err := pub(a, 3, schemaV(2), deleted(false)); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, a, 3, applyTimeout); err != nil {
		return err
	}
	// 30000342: удаление, устаревшее событие, возвращение. Модель меняется
	// сразу после публикации, как в сценарии 13.
	if err := pub(b, 2, schemaV(2), deleted(true)); err != nil {
		return err
	}
	e.rows--
	if err := e.waitDeleted(ctx, b); err != nil {
		return err
	}
	d, err := e.batch(ctx, []int64{b}, nil)
	if err != nil {
		return err
	}
	if !slices.Equal(d.NotFound, []int{0}) {
		return fmt.Errorf("батч [%d] после удаления: not_found %v, ожидалось [0]", b, d.NotFound)
	}
	if err := e.expectDeltas(ctx, m0, 5*time.Second, metrics.Inc(-1, "dataset_rows"), events("applied", 3)); err != nil {
		return fmt.Errorf("после удаления %d: %w", b, err)
	}
	if err := pub(b, 1); err != nil {
		return err
	}
	if err := e.expectDeltas(ctx, m0, 5*time.Second, events("stale", 1), metrics.Inc(-1, "dataset_rows")); err != nil {
		return fmt.Errorf("событие версии 1 после удаления %d: %w", b, err)
	}
	if err := e.expectGone(ctx, b); err != nil {
		return fmt.Errorf("после устаревшего события: %w", err)
	}
	if err := pub(b, 3); err != nil {
		return err
	}
	e.rows++
	if err := e.waitVersion(ctx, b, 3, applyTimeout); err != nil {
		return fmt.Errorf("событие версии 3 должно вернуть удалённый артикул: %w", err)
	}
	// 30000343: schema_version 1 с лишним полем deleted: true, поле игнорируется
	if err := pub(c, 2, deleted(true)); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, c, 2, applyTimeout); err != nil {
		return fmt.Errorf("schema_version 1 с полем deleted: true не должен удалять артикул: %w", err)
	}
	// Неизвестная версия схемы уходит в DLQ
	unknown, _ := cardEvent(a, 4, dataset.WeightCard(a, 4), schemaV(3))
	acks, err := e.publish(ctx, unknown)
	if err != nil {
		return err
	}
	letters, err := e.newDeadLetters(ctx, dlq0[0], 1, 10*time.Second)
	if err != nil {
		return err
	}
	if err := matchLetter(letters, acks[0], "unknown_schema_version", unknown.Value); err != nil {
		return err
	}
	deltas := append(eventDeltas(5, 0, 1, 1), metrics.Inc(0, "dataset_rows"),
		metrics.Inc(1, "consumer_dlq_total", "reason", "unknown_schema_version"),
		metrics.Inc(0, "consumer_dlq_total", "reason", "invalid_json"), metrics.Inc(0, "consumer_dlq_total", "reason", "schema_violation"))
	if err := e.expectDeltas(ctx, m0, 5*time.Second, deltas...); err != nil {
		return err
	}
	if len(letters) != 1 {
		return fmt.Errorf("в %s %d новых конвертов, ожидался один", ports.TopicDLQ, len(letters))
	}
	for _, x := range [][2]int64{{a, 3}, {b, 3}, {c, 2}} {
		if _, err := e.expectState(ctx, x[0], int(x[1]), weightCells(x[0], float64(x[1])), ""); err != nil {
			return err
		}
	}
	return nil
}
