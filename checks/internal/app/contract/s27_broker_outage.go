package contract

import (
	"context"
	"fmt"
	"time"
)

// Сценарий 27 broker_outage, этап 3, факультативный, таймаут 150 секунд:
// reset_peer на 20 секунд и восстановление без перезапуска контейнера.
func s27BrokerOutage(ctx context.Context, e *Env) error {
	const a = 30000603
	if err := e.Faults.Ready(ctx); err != nil {
		return err
	}
	articles := seq(30000101, 100)
	started0, err := e.Containers.StartedAt(ctx, "app")
	if err != nil {
		return err
	}
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if _, err := e.batch(ctx, articles, nil); err != nil { // соединение до замера
		return err
	}
	// reset_peer: открытые соединения сервиса с брокером сбрасываются, новые сбрасываются сразу
	if err := e.Faults.Add(ctx, "broker_outage", "reset_peer", "downstream", map[string]any{"timeout": 0}); err != nil {
		return err
	}
	defer e.removeToxic(ctx, "broker_outage")
	outage := time.Now()
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return fmt.Errorf("батч при обрыве соединений с брокером: %w", err)
	}
	if d.Raw.Elapsed > offlineBatchMax {
		return fmt.Errorf("батч при обрыве соединений занял %v, порог %v", d.Raw.Elapsed, offlineBatchMax)
	}
	if err := expectRows(d, e.want(articles), nil); err != nil {
		return err
	}
	if _, err := e.publishWeight(ctx, a, 2, 2); err != nil { // напрямую в брокер, мимо прокси
		return err
	}
	lastHealth := "нет ответа"
	if err := poll(ctx, degradedWithin, 500*time.Millisecond, func() (bool, error) {
		h, err := e.health200(ctx, "при обрыве соединений")
		if err != nil {
			return false, err
		}
		lastHealth = fmt.Sprintf("код 200, status %q, kafka %q", h.Status, h.Kafka)
		return h.Status == "degraded" && h.Kafka == "down", nil
	}); err != nil {
		return fmt.Errorf("за %v после установки toxic /health не ответил 200 degraded, kafka down: %w; последний ответ: %s", degradedWithin, err, lastHealth)
	}
	if rest := outageWindow - time.Since(outage); rest > 0 {
		time.Sleep(rest)
	}
	if err := e.Faults.Delete(ctx, "broker_outage"); err != nil {
		return err
	}
	// Оба порога после снятия toxic отсчитываются от одного момента: status: ok
	// не позже outageBackWithin, событие применено не позже recoverApply.
	removed := time.Now()
	if err := poll(ctx, outageBackWithin, 500*time.Millisecond, func() (bool, error) {
		st, h, err := e.Svc.Health(ctx)
		lastHealth = fmt.Sprintf("код %d, status %q, kafka %q", st, h.Status, h.Kafka)
		return err == nil && st == 200 && h.Status == "ok", nil
	}); err != nil {
		return fmt.Errorf("после снятия toxic status: ok не вернулся за %v; последний ответ: %s", outageBackWithin, lastHealth)
	}
	rest := max(recoverApply-time.Since(removed), 0).Round(time.Millisecond)
	if err := e.waitVersion(ctx, a, 2, rest); err != nil {
		return fmt.Errorf("событие, опубликованное во время обрыва, не применено за %v после снятия toxic: %w", recoverApply, err)
	}
	started1, err := e.Containers.StartedAt(ctx, "app")
	if err != nil {
		return err
	}
	if started1 != started0 {
		return fmt.Errorf("контейнер app перезапускался: StartedAt %s, до сценария %s", started1, started0)
	}
	return e.expectNoDLQ(ctx, m0)
}
