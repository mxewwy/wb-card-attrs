package contract

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 24 replay_history, этап 3, факультативный, таймаут 90 секунд:
// 1000 перемешанных сообщений 40 артикулов с повторами; исходы сверяются с
// той же последовательностью на модели скрипта.
func s24ReplayHistory(ctx context.Context, e *Env) error {
	articles := seq(30000501, 40)
	const lastV = 16
	type pair struct {
		article int64
		version int
	}
	var pairs []pair
	for _, a := range articles {
		for v := 2; v <= lastV; v++ {
			pairs = append(pairs, pair{a, v})
		}
	}
	rng := rand.New(rand.NewSource(42))
	all := append([]pair{}, pairs...)
	for range 400 {
		all = append(all, pairs[rng.Intn(len(pairs))])
	}
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	// Та же последовательность на модели скрипта: исходы по версии артикула
	known := map[int64]int{}
	var applied, duplicate, stale float64
	msgs := make([]ports.Message, len(all))
	for i, p := range all {
		msgs[i], _ = cardEvent(p.article, p.version, dataset.LinkedCard(int64(p.version)))
		k := known[p.article]
		if k == 0 {
			k = 1 // версия из бутстрапа
		}
		switch {
		case p.version > k:
			applied++
			known[p.article] = p.version
		case p.version == k:
			duplicate++
		default:
			stale++
		}
	}
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	for i := 0; i < len(msgs); i += 100 {
		if _, err := e.publish(ctx, msgs[i:min(i+100, len(msgs))]...); err != nil {
			return err
		}
	}
	e.printf("     24 replay_history: по модели applied %v, duplicate %v, stale %v\n", applied, duplicate, stale)
	if err := e.expectDeltas(ctx, m0, 60*time.Second, eventDeltas(applied, duplicate, stale, 0)...); err != nil {
		return err
	}
	if err := poll(ctx, 10*time.Second, 200*time.Millisecond, func() (bool, error) {
		m, err := e.Svc.Metrics(ctx)
		return err == nil && lagZero(m), nil
	}); err != nil {
		return fmt.Errorf("consumer_lag не стал 0: %w", err)
	}
	for _, a := range articles {
		if _, err := e.expectState(ctx, a, lastV, linkedCells(lastV), ""); err != nil {
			return err
		}
	}
	m1, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if dlqDelta(m0, m1) != 0 || m1.Sum("dataset_rows") != m0.Sum("dataset_rows") {
		return fmt.Errorf("consumer_dlq_total изменился на %v, dataset_rows на %v; ожидалось без изменений", dlqDelta(m0, m1), m1.Sum("dataset_rows")-m0.Sum("dataset_rows"))
	}
	return nil
}
