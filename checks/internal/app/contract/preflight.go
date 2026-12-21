package contract

// Готовность и чистота окружения перед сценариями: контракт, раздел 1.

import (
	"context"
	"fmt"
	"time"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// startupObs запоминает, как сервис стал готов после up: нарушение до
// готовности сценарий 1 сообщает, даже если потом сервис поднялся.
type startupObs struct {
	ready   bool
	err     error // нарушение: недопустимый ответ до готовности или таймаут
	took    time.Duration
	readyAt time.Time
}

// observeStartup опрашивает /health раз в 2 секунды не дольше 60 секунд. До
// готовности допустимы только отказ соединения и 503 со status: loading.
func (e *Env) observeStartup(ctx context.Context) startupObs {
	start := time.Now()
	var obs startupObs
	var last string
	err := poll(ctx, 60*time.Second, 2*time.Second, func() (bool, error) {
		st, h, err := e.Svc.Health(ctx)
		switch {
		case err != nil:
			last = "отказ соединения: " + err.Error()
		case st == 200 && h.Status == "ok":
			return true, nil
		case st == 503 && h.Status == "loading":
			last = "503 loading"
		default:
			last = fmt.Sprintf("код %d, status %q", st, h.Status)
			if obs.err == nil {
				obs.err = fmt.Errorf("до готовности /health ответил: %s; допустимы только отказ соединения и 503 loading", last)
			}
		}
		return false, nil
	})
	obs.took = time.Since(start)
	if err != nil {
		obs.err = fmt.Errorf("/health не ответил 200 со status: ok за 60 секунд, последний ответ: %s", last)
		return obs
	}
	obs.ready, obs.readyAt = true, time.Now()
	return obs
}

// checkClean проверяет чистоту окружения: топики пусты, в датасете 1000 строк,
// артикул 30000301 имеет версию 1.
func (e *Env) checkClean(ctx context.Context) error {
	for topic, parts := range map[string]int{ports.TopicUpdated: ports.TopicPartitions, ports.TopicDLQ: 1} {
		end, err := e.Broker.EndOffsets(ctx, topic, parts)
		if err != nil {
			return err
		}
		for p, off := range end {
			if off != 0 {
				return fmt.Errorf("конечный offset %s[%d] равен %d, ожидался 0", topic, p, off)
			}
		}
	}
	m, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if rows := m.Sum("dataset_rows"); !m.Has("dataset_rows") || rows != dataset.Rows {
		return fmt.Errorf("dataset_rows равен %v, ожидалось %d", rows, dataset.Rows)
	}
	st, found, err := e.Svc.State(ctx, 30000301)
	if err != nil {
		return err
	}
	if !found || st.Version != 1 {
		return fmt.Errorf("артикул 30000301: найден %v, версия %d, ожидалась версия 1", found, st.Version)
	}
	return nil
}
