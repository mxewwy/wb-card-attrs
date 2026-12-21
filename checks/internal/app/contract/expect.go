package contract

// Ожидания сценариев: ячейки из датасета, батч, состояние артикула, /health,
// опрос до таймаута и приросты метрик.

import (
	"context"
	"fmt"
	"slices"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/checks/internal/scenario"
	"example.com/card-attrs/internal/dataset"
)

// cellsOf переводит ячейки датасета в вид ответа API.
func cellsOf(c []dataset.Cell) ports.Cells {
	out := ports.Cells{}
	for i, k := range dataset.Keys() {
		switch c[i].Status {
		case dataset.Present:
			switch k.Type {
			case dataset.TypeInt:
				out[k.Name] = ports.Present(float64(c[i].Int))
			case dataset.TypeFloat:
				out[k.Name] = ports.Present(c[i].Float)
			default:
				out[k.Name] = ports.Present(c[i].Str)
			}
		case dataset.Unparsed:
			out[k.Name] = ports.Unparsed
		default:
			out[k.Name] = ports.Absent
		}
	}
	return out
}

func regularCells(article int64) ports.Cells { return cellsOf(dataset.RegularCells(article)) }

func weightCells(article int64, weight float64) ports.Cells {
	return cellsOf(dataset.WeightCells(article, weight))
}

// linkedCells для сценариев 22 и 24: по ячейкам карточки видно, какой
// версией v они записаны.
func linkedCells(v int) ports.Cells { return cellsOf(dataset.LinkedCells(int64(v))) }

// want возвращает ожидаемые ячейки бутстрапа для списка артикулов; артикулы
// вне датасета дают nil, то есть позицию в not_found.
func (e *Env) want(articles []int64) []ports.Cells {
	out := make([]ports.Cells, len(articles))
	for i, a := range articles {
		if c := dataset.BootstrapCells(a, e.Variant.Override); c != nil {
			out[i] = cellsOf(c)
		}
	}
	return out
}

// batch отправляет батч и раскодирует ответ 200: articles повторяют запрос, в
// cols запрошенные ключи. keys == nil это батч по умолчанию.
func (e *Env) batch(ctx context.Context, articles []int64, keys []string) (*ports.Batch, error) {
	d, err := e.Svc.Batch(ctx, articles, keys)
	if err != nil {
		return nil, err
	}
	if len(d.Articles) != len(articles) {
		return nil, fmt.Errorf("батч: в ответе %d артикулов, в запросе %d", len(d.Articles), len(articles))
	}
	for i, a := range articles {
		if d.Articles[i] != a {
			return nil, fmt.Errorf("батч: articles[%d] = %d, в запросе %d", i, d.Articles[i], a)
		}
	}
	wantKeys := keys
	if len(wantKeys) == 0 {
		wantKeys = catalogKeys
	}
	if len(d.Encs) != len(wantKeys) {
		return nil, fmt.Errorf("батч: в cols %d ключей, запрошено %d", len(d.Encs), len(wantKeys))
	}
	for _, k := range wantKeys {
		if _, ok := d.Encs[k]; !ok {
			return nil, fmt.Errorf("батч: в cols нет ключа %s", k)
		}
	}
	return d, nil
}

// expectRows сравнивает раскодированные ячейки с ожиданием; want[p] == nil
// означает, что позиция должна быть в not_found.
func expectRows(d *ports.Batch, want []ports.Cells, keys []string) error {
	if len(keys) == 0 {
		keys = catalogKeys
	}
	for p, w := range want {
		got := d.Rows[p]
		if (w == nil) != (got == nil) {
			return fmt.Errorf("артикул %d на позиции %d: not_found %v, ожидалось %v", d.Articles[p], p, got == nil, w == nil)
		}
		if w == nil {
			continue
		}
		for _, k := range keys {
			if got[k] != w[k] {
				return fmt.Errorf("артикул %d, ключ %s: получено %v, ожидалось %v", d.Articles[p], k, got[k], w[k])
			}
		}
	}
	return nil
}

// stateCells проверяет типы значений ячеек состояния и переводит их в вид
// ячеек батча.
func stateCells(s ports.ArticleState) (ports.Cells, error) {
	out := ports.Cells{}
	for _, k := range catalogKeys {
		c, ok := s.Cells[k]
		if !ok {
			return nil, fmt.Errorf("состояние %d: в cells нет ключа %s", s.Article, k)
		}
		switch c.Status {
		case ports.StatusPresent:
			switch v := c.Value.(type) {
			case string:
				if k == dataset.KeyItems || k == dataset.KeyWeight {
					return nil, fmt.Errorf("состояние %d: %s должен быть числом, получена строка %q", s.Article, k, v)
				}
				out[k] = ports.Present(v)
			case float64:
				if k == dataset.KeyCountry || k == dataset.KeyCert {
					return nil, fmt.Errorf("состояние %d: %s должен быть строкой, получено число %v", s.Article, k, v)
				}
				out[k] = ports.Present(v)
			default:
				return nil, fmt.Errorf("состояние %d: %s present без значения", s.Article, k)
			}
		case ports.StatusAbsent, ports.StatusUnparsed:
			if c.Value != nil {
				return nil, fmt.Errorf("состояние %d: %s %s со значением %v, ожидался null", s.Article, k, c.Status, c.Value)
			}
			out[k] = ports.Cell{Status: c.Status}
		default:
			return nil, fmt.Errorf("состояние %d: %s: неизвестный статус %q", s.Article, k, c.Status)
		}
	}
	return out, nil
}

// expectState проверяет версию и ячейки артикула; updatedAt == "" не проверяется.
func (e *Env) expectState(ctx context.Context, article int64, version int, want ports.Cells, updatedAt string) (ports.ArticleState, error) {
	st, found, err := e.Svc.State(ctx, article)
	if err != nil {
		return st, err
	}
	if !found {
		return st, fmt.Errorf("состояние %d: 404, ожидалась версия %d", article, version)
	}
	if st.Article != article || st.Version != version {
		return st, fmt.Errorf("состояние %d: article %d version %d, ожидалась версия %d", article, st.Article, st.Version, version)
	}
	if want != nil {
		got, err := stateCells(st)
		if err != nil {
			return st, err
		}
		for _, k := range catalogKeys {
			if got[k] != want[k] {
				return st, fmt.Errorf("состояние %d, ключ %s: получено %v, ожидалось %v", article, k, got[k], want[k])
			}
		}
	}
	if updatedAt != "" && !sameTime(st.UpdatedAt, updatedAt) {
		return st, fmt.Errorf("состояние %d: updated_at %q, ожидался occurred_at события %q", article, st.UpdatedAt, updatedAt)
	}
	return st, nil
}

func sameTime(a, b string) bool {
	ta, errA := time.Parse(time.RFC3339Nano, a)
	tb, errB := time.Parse(time.RFC3339Nano, b)
	return errA == nil && errB == nil && ta.Equal(tb)
}

// expectSpecials проверяет, что особые артикулы отдают ячейки раздела 1.1.
func (e *Env) expectSpecials(ctx context.Context) error {
	articles := seq(30000001, 12)
	d, err := e.batch(ctx, articles, nil)
	if err != nil {
		return err
	}
	return expectRows(d, e.want(articles), nil)
}

// expectGone требует ответ 404 на запрос состояния артикула.
func (e *Env) expectGone(ctx context.Context, article int64) error {
	_, found, err := e.Svc.State(ctx, article)
	if err != nil {
		return fmt.Errorf("артикул %d: %w", article, err)
	}
	if found {
		return fmt.Errorf("артикул %d найден, ожидался 404", article)
	}
	return nil
}

// health200 запрашивает /health и требует код 200; when попадает в сообщение
// об ошибке и называет момент сценария.
func (e *Env) health200(ctx context.Context, when string) (ports.Health, error) {
	st, h, err := e.Svc.Health(ctx)
	if err != nil {
		return h, fmt.Errorf("/health %s: %w", when, err)
	}
	if st != 200 {
		return h, fmt.Errorf("/health %s: код %d, ожидался 200", when, st)
	}
	return h, nil
}

// Опрос до таймаута: "дождаться применения" и ожидание записи в логе.

var poll = scenario.Poll

// waitVersion выполняет правило "дождаться применения": опрос состояния раз в
// 100 мс, пока версия не станет ожидаемой, не дольше timeout после
// подтверждения публикации.
func (e *Env) waitVersion(ctx context.Context, article int64, version int, timeout time.Duration) error {
	last := "нет ответа"
	err := poll(ctx, timeout, 100*time.Millisecond, func() (bool, error) {
		st, found, err := e.Svc.State(ctx, article)
		switch {
		case err != nil:
			last = err.Error()
		case !found:
			last = "404"
		default:
			last = fmt.Sprintf("version %d", st.Version)
			return st.Version == version, nil
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("артикул %d: версия %d не появилась за %v, последнее состояние: %s", article, version, timeout, last)
	}
	return nil
}

// waitDeleted ждёт применения события с deleted: true, то есть ответа 404 на
// запрос состояния.
func (e *Env) waitDeleted(ctx context.Context, article int64) error {
	if err := poll(ctx, applyTimeout, 100*time.Millisecond, func() (bool, error) {
		_, found, err := e.Svc.State(ctx, article)
		return err == nil && !found, nil
	}); err != nil {
		return fmt.Errorf("артикул %d после deleted: true: состояние не стало 404: %w", article, err)
	}
	return nil
}

// waitLog ждёт запись лога с заданным event, для которой match вернул true.
func (e *Env) waitLog(ctx context.Context, timeout time.Duration, event string, match func(map[string]any) bool) error {
	var lastErr error
	err := poll(ctx, timeout, 500*time.Millisecond, func() (bool, error) {
		recs, err := e.Containers.Records(ctx, event)
		lastErr = err
		return slices.ContainsFunc(recs, match), nil
	})
	if err != nil && lastErr != nil {
		return fmt.Errorf("%w: %w", err, lastErr)
	}
	return err
}

// Правило "ожидание прироста" из раздела 4 контракта и счётчики консьюмера.

func events(result string, want float64) metrics.Delta {
	return metrics.Inc(want, "consumer_events_total", "topic", ports.TopicUpdated, "result", result)
}

func eventDeltas(applied, duplicate, stale, errs float64) []metrics.Delta {
	return []metrics.Delta{events("applied", applied), events("duplicate", duplicate), events("stale", stale), events("error", errs)}
}

func cellDeltas(pres, abs, unp, notFound float64) []metrics.Delta {
	return []metrics.Delta{
		metrics.Inc(pres, "batch_cells_total", "status", "present"), metrics.Inc(abs, "batch_cells_total", "status", "absent"),
		metrics.Inc(unp, "batch_cells_total", "status", "unparsed"), metrics.Inc(notFound, "batch_cells_total", "status", "not_found"),
	}
}

// expectDeltas реализует правило "ожидание прироста" из раздела 4 контракта:
// опрос /metrics раз в 200 мс до таймаута, пока все приросты не достигнуты,
// затем точное равенство. Прирост больше ожидаемого это ошибка.
func (e *Env) expectDeltas(ctx context.Context, before metrics.Metrics, timeout time.Duration, want ...metrics.Delta) error {
	var last metrics.Metrics
	var reason error
	err := poll(ctx, timeout, 200*time.Millisecond, func() (bool, error) {
		m, err := e.Svc.Metrics(ctx)
		if err == nil {
			last = m
			err = metrics.CheckDeltas(before, last, false, want)
		}
		reason = err
		return reason == nil, nil
	})
	if err != nil {
		return fmt.Errorf("%w (%w)", reason, err)
	}
	return metrics.CheckDeltas(before, last, true, want)
}

// lagZero сообщает, что отставание известно по всем партициям и равно 0.
func lagZero(m metrics.Metrics) bool {
	for p := range ports.TopicPartitions {
		if !m.Has("consumer_lag", "topic", ports.TopicUpdated, "partition", fmt.Sprint(p)) {
			return false
		}
	}
	return m.Sum("consumer_lag", "topic", ports.TopicUpdated) == 0
}

func dlqDelta(m0, m1 metrics.Metrics) float64 {
	return m1.Sum("consumer_dlq_total") - m0.Sum("consumer_dlq_total")
}

// expectNoDLQ требует, чтобы consumer_dlq_total не вырос со снимка m0.
func (e *Env) expectNoDLQ(ctx context.Context, m0 metrics.Metrics) error {
	m1, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if d := dlqDelta(m0, m1); d != 0 {
		return fmt.Errorf("consumer_dlq_total вырос на %v, ожидалось без изменений", d)
	}
	return nil
}

// expectAbsolute проверяет абсолютные значения счётчиков после рестарта.
func expectAbsolute(m metrics.Metrics, name, label string, want map[string]float64, extra ...string) error {
	for v, w := range want {
		labels := append([]string{label, v}, extra...)
		if got := m.Sum(name, labels...); got != w {
			return fmt.Errorf("%s{%s=%q} после рестарта равен %v, ожидалось %v", name, label, v, got, w)
		}
	}
	return nil
}
