package contract

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 22 consistent_read, этап 3, факультативный, таймаут 90 секунд:
// пока писатель публикует связанные версии, читатели проверяют, что ячейки
// артикула из одной версии и версия не убывает.
func s22ConsistentRead(ctx context.Context, e *Env) error {
	articles := seq(30000401, 20)
	const lastV = 52
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	round := func(v int) []ports.Message {
		msgs := make([]ports.Message, len(articles))
		for i, a := range articles {
			msgs[i], _ = cardEvent(a, v, dataset.LinkedCard(int64(v)))
		}
		return msgs
	}
	if _, err := e.publish(ctx, round(2)...); err != nil {
		return err
	}
	for _, a := range articles {
		if err := e.waitVersion(ctx, a, 2, applyTimeout); err != nil {
			return err
		}
	}
	// Писатель: версии 3..52 по кругу, 20 событий раз в 100 мс, около 200 в секунду
	var stop atomic.Bool
	writerErr := make(chan error, 1)
	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for v := 3; v <= lastV; v++ {
			if _, err := e.publish(ctx, round(v)...); err != nil {
				writerErr <- err
				return
			}
			<-t.C
		}
		writerErr <- nil
	}()
	// Читатели: 8 без пауз
	var wg sync.WaitGroup
	var responses atomic.Int64
	readerErr := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			seen := make([]int, len(articles))
			for !stop.Load() {
				d, err := e.batch(ctx, articles, nil)
				if err != nil {
					readerErr <- err
					return
				}
				responses.Add(1)
				for p, row := range d.Rows {
					if row == nil {
						readerErr <- fmt.Errorf("артикул %d в not_found", articles[p])
						return
					}
					items, ok := row[dataset.KeyItems].Value.(float64)
					v := int(items)
					if !ok || !row.Equal(linkedCells(v), catalogKeys) {
						readerErr <- fmt.Errorf("рваное чтение: артикул %d, ячейки %v не соответствуют одной версии", articles[p], row)
						return
					}
					if v < seen[p] {
						readerErr <- fmt.Errorf("артикул %d: версия в ответах убыла с %d до %d", articles[p], seen[p], v)
						return
					}
					seen[p] = v
				}
			}
		})
	}
	finish := func() error {
		if err := <-writerErr; err != nil {
			return err
		}
		return poll(ctx, 60*time.Second, 200*time.Millisecond, func() (bool, error) {
			select {
			case err := <-readerErr:
				return false, err
			default:
			}
			m, err := e.Svc.Metrics(ctx)
			if err == nil {
				applied := m.Sum("consumer_events_total", "topic", ports.TopicUpdated, "result", "applied") - m0.Sum("consumer_events_total", "topic", ports.TopicUpdated, "result", "applied")
				return lagZero(m) && applied >= 1020, nil
			}
			return false, nil // ошибка чтения метрик повторяется до таймаута
		})
	}
	err = finish()
	stop.Store(true)
	wg.Wait()
	if err != nil {
		return err
	}
	select {
	case err := <-readerErr:
		return err
	default:
	}
	e.printf("     22 consistent_read: %d ответов у 8 читателей\n", responses.Load())
	if responses.Load() < 100 {
		return fmt.Errorf("ответов %d, ожидалось не меньше 100", responses.Load())
	}
	for _, a := range articles {
		if _, err := e.expectState(ctx, a, lastV, linkedCells(lastV), ""); err != nil {
			return err
		}
	}
	return e.expectDeltas(ctx, m0, 5*time.Second, eventDeltas(1020, 0, 0, 0)...)
}
