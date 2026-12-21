package contract

import (
	"context"
	"fmt"
	"time"
)

// Сценарий 25 broker_down, этап 3, факультативный, таймаут 150 секунд:
// остановленный брокер и восстановление без перезапуска контейнера.
func s25BrokerDown(ctx context.Context, e *Env) error {
	const a = 30000461
	articles := seq(30000101, 10)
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
	if err := e.Containers.Stop(ctx, "kafka", 0); err != nil {
		return err
	}
	restarted := false
	defer func() {
		if !restarted {
			_ = e.Containers.Start(context.WithoutCancel(ctx), "kafka") // уборка после сценария, его результат уже определён
		}
	}()
	stopped := time.Now()
	degraded := false
	lastHealth := "нет ответа"
	checkHealth := func() error {
		h, err := e.health200(ctx, "при остановленном брокере")
		if err != nil {
			return err
		}
		lastHealth = fmt.Sprintf("status %q, kafka %q", h.Status, h.Kafka)
		if h.Status == "degraded" && h.Kafka == "down" {
			degraded = true
		}
		return nil
	}
	for i := range 3 {
		d, err := e.batch(ctx, articles, nil)
		if err != nil {
			return fmt.Errorf("батч %d при остановленном брокере: %w", i+1, err)
		}
		if err := expectRows(d, e.want(articles), nil); err != nil {
			return err
		}
		if d.Raw.Elapsed > offlineBatchMax {
			return fmt.Errorf("батч %d при остановленном брокере занял %v, порог %v", i+1, d.Raw.Elapsed, offlineBatchMax)
		}
		next := stopped.Add(time.Duration(i+1) * 5 * time.Second)
		if i == 2 {
			next = stopped.Add(degradedWithin)
		}
		for time.Now().Before(next) && (i < 2 || !degraded) {
			if !degraded {
				if err := checkHealth(); err != nil {
					return err
				}
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	if !degraded {
		return fmt.Errorf("за %v после остановки брокера /health не ответил 200 со status: degraded и kafka: down; последний ответ: %s", degradedWithin, lastHealth)
	}
	if err := e.Containers.Start(ctx, "kafka"); err != nil {
		return err
	}
	restarted = true
	if err := poll(ctx, brokerBackWithin, 500*time.Millisecond, func() (bool, error) {
		st, h, err := e.Svc.Health(ctx)
		lastHealth = fmt.Sprintf("код %d, status %q, kafka %q", st, h.Status, h.Kafka)
		return err == nil && st == 200 && h.Status == "ok", nil
	}); err != nil {
		return fmt.Errorf("после старта брокера status: ok не вернулся за %v; последний ответ: %s", brokerBackWithin, lastHealth)
	}
	if err := poll(ctx, 30*time.Second, time.Second, func() (bool, error) {
		_, err := e.publishWeight(ctx, a, 2, 2)
		return err == nil, nil
	}); err != nil {
		return fmt.Errorf("публикация после старта брокера: %w", err)
	}
	if err := e.waitVersion(ctx, a, 2, recoverApply); err != nil {
		return err
	}
	started1, err := e.Containers.StartedAt(ctx, "app")
	if err != nil {
		return err
	}
	if started1 != started0 {
		return fmt.Errorf("контейнер app перезапускался: StartedAt %s, до сценария %s; консьюмер должен восстановиться сам", started1, started0)
	}
	return e.expectNoDLQ(ctx, m0)
}
