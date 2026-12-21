package contract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"example.com/card-attrs/checks/internal/ports"
)

// Пороги сценария 21 (контракт, раздел 6) зависят от машины проверки.
const (
	latencyRate        = 200                   // запросов в секунду
	latencyDuration    = 30 * time.Second      // длительность нагрузки
	latencyP95Max      = 20 * time.Millisecond // p95 на стороне клиента
	latencyMinRequests = 5700                  // из 6000
	latencyWorkers     = 64                    // предел одновременных запросов внутреннего цикла
)

// Сценарий 21 latency, этап 2, факультативный: 200 запросов в секунду 30
// секунд; нагрузку даёт k6, если он есть, иначе внутренний цикл.
func s21Latency(ctx context.Context, e *Env) error {
	articles := seq(30000101, 100)
	if _, err := e.batch(ctx, articles, nil); err != nil { // соединение и первый ответ до замера
		return err
	}
	var p95 time.Duration
	var errs, requests int
	if e.Load.Available() {
		sum, err := e.Load.Run(ctx)
		if err != nil {
			return err
		}
		p95 = time.Duration(sum.P95 * float64(time.Millisecond))
		requests = int(sum.Requests)
		errs = int(sum.Failed*sum.Requests + 0.5)
		e.printf("     21 latency: k6 run %s, p95 %.1f мс, запросов %d, неуспешных %d\n", e.Load.Script(), sum.P95, requests, errs)
	} else {
		durations, failed := e.loadLoop(ctx, articles)
		if len(durations) == 0 {
			return errors.New("внутренний цикл не выполнил ни одного запроса")
		}
		slices.Sort(durations)
		p95 = durations[len(durations)*95/100]
		requests, errs = len(durations), failed
		e.printf("     21 latency: внутренний цикл (k6 нет в PATH или нет %s), p50 %.1f мс, p95 %.1f мс, p99 %.1f мс, запросов %d, неуспешных %d\n",
			e.Load.Script(), ms(durations[len(durations)/2]), ms(p95), ms(durations[len(durations)*99/100]), requests, errs)
	}
	if errs > 0 || p95 > latencyP95Max || requests < latencyMinRequests {
		return fmt.Errorf("p95 %.1f мс (порог %v), неуспешных %d (ожидалось 0), запросов %d (не меньше %d)", ms(p95), latencyP95Max, errs, requests, latencyMinRequests)
	}
	return nil
}

// loadLoop даёт нагрузку сценария 21 без k6. Запросы уходят с постоянным
// темпом независимо от времени ответа, иначе медленный сервис сам снижал бы
// себе нагрузку; запрос без свободного исполнителя пропускается и не считается.
func (e *Env) loadLoop(ctx context.Context, articles []int64) (durations []time.Duration, failed int) {
	body, _ := json.Marshal(map[string]any{"articles": articles})
	total := int(latencyDuration.Seconds()) * latencyRate
	step := time.Second / latencyRate
	sem := make(chan struct{}, latencyWorkers)
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < total && ctx.Err() == nil; i++ {
		if wait := time.Until(start.Add(time.Duration(i) * step)); wait > 0 {
			time.Sleep(wait)
		}
		select {
		case sem <- struct{}{}:
		default:
			continue
		}
		wg.Go(func() {
			defer func() { <-sem }()
			r, err := e.Svc.Post(ctx, ports.BatchRoute, body, nil)
			mu.Lock()
			defer mu.Unlock()
			if err != nil || r.Status != 200 {
				failed++
				return
			}
			durations = append(durations, r.Elapsed)
		})
	}
	wg.Wait()
	return durations, failed
}
