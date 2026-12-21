package contract

import (
	"context"
	"fmt"
	"time"
)

// Сценарий 1 health, этап 2: готовность после up (её наблюдает observeStartup);
// в прогоне этапа 3 ещё брокер, отставание и снапшот.
func s01Health(ctx context.Context, e *Env) error {
	obs := e.startup
	if obs.err != nil {
		return obs.err
	}
	st, h, err := e.Svc.Health(ctx)
	if err != nil {
		return fmt.Errorf("/health: %w", err)
	}
	if st != 200 || h.Status != "ok" {
		return fmt.Errorf("/health: код %d, status %q; ожидался 200 ok", st, h.Status)
	}
	if !e.full() {
		return nil
	}
	if h.Kafka != "up" || h.Consumer == nil || h.Consumer.Lag == nil || *h.Consumer.Lag != 0 {
		return fmt.Errorf("/health: kafka %q, consumer %+v; ожидались kafka: up и consumer.lag: 0", h.Kafka, h.Consumer)
	}
	if e.clean {
		m, err := e.Svc.Metrics(ctx)
		if err != nil {
			return err
		}
		for res, want := range map[string]float64{"missing": 1, "ok": 0, "crc_mismatch": 0, "schema_mismatch": 0} {
			if got := m.Sum("snapshot_load_total", "result", res); got != want {
				return fmt.Errorf("snapshot_load_total{result=%q} равен %v, на чистом окружении ожидалось %v", res, got, want)
			}
		}
	}
	// Первая версия снапшота пишется не позже одного интервала после готовности
	last := ""
	wait := max(15*time.Second-time.Since(obs.readyAt), time.Second)
	if err := poll(ctx, wait, 500*time.Millisecond, func() (bool, error) {
		_, h, err := e.Svc.Health(ctx)
		if err != nil || h.Snapshot == nil {
			last = fmt.Sprintf("%v %v", h, err)
			return false, nil
		}
		last = fmt.Sprintf("version %d, age_seconds %v", h.Snapshot.Version, h.Snapshot.AgeSeconds)
		if h.Snapshot.AgeSeconds != nil {
			last = fmt.Sprintf("version %d, age_seconds %.1f", h.Snapshot.Version, *h.Snapshot.AgeSeconds)
		}
		return h.Snapshot.Version >= 1 && h.Snapshot.AgeSeconds != nil && *h.Snapshot.AgeSeconds < 10, nil
	}); err != nil {
		return fmt.Errorf("не позже 15 секунд после готовности ожидались snapshot.version >= 1 и age_seconds < 10; получено: %s", last)
	}
	return nil
}
