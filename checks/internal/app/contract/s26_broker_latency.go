package contract

import (
	"context"
	"fmt"
	"time"
)

// Сценарий 26 broker_latency, этап 3, факультативный, таймаут 120 секунд:
// задержка до брокера не задевает синхронный путь.
func s26BrokerLatency(ctx context.Context, e *Env) error {
	if err := e.Faults.Ready(ctx); err != nil {
		return err
	}
	articles := seq(30000101, 100)
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if _, err := e.batch(ctx, articles, nil); err != nil { // соединение до замера
		return err
	}
	if err := e.Faults.Add(ctx, "broker_latency", "latency", "downstream", map[string]any{"latency": latencyToxicMS, "jitter": 0}); err != nil {
		return err
	}
	defer e.removeToxic(ctx, "broker_latency")
	if _, err := e.publishWeight(ctx, 30000601, 2, 2); err != nil {
		return err
	}
	published := time.Now()
	var appliedIn time.Duration
	for i := range 20 {
		tick := time.Now()
		d, err := e.batch(ctx, articles, nil)
		if err != nil {
			return fmt.Errorf("батч %d под toxic latency: %w", i+1, err)
		}
		if d.Raw.Elapsed > offlineBatchMax {
			return fmt.Errorf("батч %d под toxic latency занял %v, порог %v: синхронный путь не должен зависеть от брокера", i+1, d.Raw.Elapsed, offlineBatchMax)
		}
		if err := expectRows(d, e.want(articles), nil); err != nil {
			return err
		}
		if _, err := e.health200(ctx, "под toxic latency"); err != nil {
			return err
		}
		for appliedIn == 0 { // опрос состояния до следующего батча
			if st, found, err := e.Svc.State(ctx, 30000601); err == nil && found && st.Version == 2 {
				appliedIn = time.Since(published)
				break
			}
			if time.Since(tick) > 900*time.Millisecond {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if wait := time.Second - time.Since(tick); wait > 0 {
			time.Sleep(wait)
		}
	}
	if appliedIn == 0 || appliedIn > latencyToxicApply {
		return fmt.Errorf("событие 30000601 под toxic latency %d мс: применено за %v (0 означает не применено), порог %v", latencyToxicMS, appliedIn, latencyToxicApply)
	}
	e.printf("     26 broker_latency: событие под toxic latency %d мс применено за %.1f с\n", latencyToxicMS, appliedIn.Seconds())
	if err := e.Faults.Delete(ctx, "broker_latency"); err != nil {
		return err
	}
	if _, err := e.publishWeight(ctx, 30000602, 2, 2); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, 30000602, 2, applyTimeout); err != nil {
		return fmt.Errorf("после снятия toxic: %w", err)
	}
	return e.expectNoDLQ(ctx, m0)
}
