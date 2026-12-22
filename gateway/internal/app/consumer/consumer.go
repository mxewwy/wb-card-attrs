// Package consumer читает топик card-events, нормализует события и передаёт
// их ядру микробатчами: ядро решает судьбу каждого события по версии и
// публикует микробатч одним представлением (контракт, раздел 3).
package consumer

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/domain/apply"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
)

// ErrCoreLost возвращает Run, если ядро перезапустилось без состояния.
var ErrCoreLost = errors.New("core lost its state")

// maxRetryPause ограничивает паузу между повторами: без потолка удвоение при
// больших CONSUMER_RETRY_BASE переполняет time.Duration. Сценарии 25 и 27 ждут
// применения не дольше 30 секунд после возврата брокера, 10 секунд оставляют
// на это две попытки.
const maxRetryPause = 10 * time.Second

const coreRetryPause = 200 * time.Millisecond

// maxBatch задаёт порог сообщений микробатча, после которого чтения не добавляются.
const maxBatch = 500

// brokerDownAfter: брокер считается недоступным, если операции не удаются дольше.
const brokerDownAfter = 2 * time.Second

// coreLogEvery прореживает записи об отвергнутом Apply: первая и каждая 20-я.
const coreLogEvery = 20

// Config задаёт параметры консьюмера.
type Config struct {
	Topic       string
	MaxAttempts int           // попыток в одном цикле повторов, CONSUMER_MAX_ATTEMPTS
	RetryBase   time.Duration // верхняя граница первой паузы, дальше удвоение, CONSUMER_RETRY_BASE
	Start       map[int]int64 // offset из загруженного снапшота; партиция без offset читается с начала
}

// Consumer читает топик и применяет события через ядро.
type Consumer struct {
	src     ports.EventSource
	dlq     ports.DeadLetter
	core    ports.CoreApplier
	norm    *normalize.Normalizer
	cfg     Config
	m       ports.Metrics
	state   *health.State
	onReady func()

	// Тесты подменяют паузы, случайность и порог недоступности брокера.
	sleep     func(context.Context, time.Duration)
	randN     func(n int64) int64 // случайное число в [0, n)
	downAfter time.Duration

	lastSuccess atomic.Pointer[time.Time]
}

// New создаёт консьюмер. onReady вызывается один раз, когда догнаны конечные
// offset всех партиций, какими они были на момент старта.
func New(src ports.EventSource, dlq ports.DeadLetter, core ports.CoreApplier, norm *normalize.Normalizer, cfg Config, m ports.Metrics, state *health.State, onReady func()) *Consumer {
	c := &Consumer{
		src: src, dlq: dlq, core: core, norm: norm, cfg: cfg, m: m, state: state, onReady: onReady,
		sleep: sleepCtx, randN: rand.Int64N, downAfter: brokerDownAfter,
	}
	c.lastSuccess.Store(new(time.Now()))
	return c
}

type fetched struct {
	partition int
	msgs      []ports.Message
	end       int64
	reset     bool // offset партиции сброшен на начало
}

// Run читает топик до отмены контекста. Ошибки брокера не завершают цикл: они
// повторяются, пока брокер не вернётся.
func (c *Consumer) Run(ctx context.Context) error {
	// Чтение партиций останавливается и при выходе по ErrCoreLost.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.markSuccess()
	var partitions []int
	err := c.retry(ctx, opPartitions, -1, -1, func(ctx context.Context) error {
		var err error
		partitions, err = c.src.Partitions(ctx)
		if err == nil && len(partitions) == 0 {
			err = errors.New("topic has no partitions")
		}
		return err
	})
	if err != nil {
		return err
	}
	slices.Sort(partitions)

	next := make(map[int]int64, len(partitions))
	maps.Copy(next, c.cfg.Start)
	missing := map[int]int64{}
	for _, p := range partitions {
		if _, ok := next[p]; !ok {
			next[p], missing[p] = 0, 0
		}
	}
	if len(missing) > 0 {
		if _, err := c.applyCore(ctx, nil, missing); err != nil {
			return err
		}
	}
	c.state.SetPartitions(len(partitions))

	ch := make(chan fetched)
	var wg sync.WaitGroup
	for _, p := range partitions {
		offset := next[p] // next меняет цикл применения, горутина получает копию
		wg.Go(func() { c.fetchLoop(ctx, p, offset, ch) })
	}
	defer func() { cancel(); wg.Wait() }()

	target := map[int]int64{} // конечные offset на момент старта
	ready := false
	for {
		var batch []fetched
		select {
		case <-ctx.Done():
			return ctx.Err()
		case f := <-ch:
			batch = append(batch, f)
		}
		// Добираем уже прочитанное, пока сообщений меньше maxBatch; чтение
		// добавляется целиком и может превысить порог.
		for n := len(batch[0].msgs); n < maxBatch; {
			select {
			case f := <-ch:
				batch = append(batch, f)
				n += len(f.msgs)
				continue
			default:
			}
			break
		}
		for _, f := range batch {
			if f.reset {
				next[f.partition] = 0
				if _, err := c.applyCore(ctx, nil, map[int]int64{f.partition: 0}); err != nil {
					return err
				}
			}
		}
		if err := c.applyBatch(ctx, batch, next); err != nil {
			return err
		}
		for _, f := range batch {
			if _, ok := target[f.partition]; !ok {
				target[f.partition] = f.end
			}
			lag := max(f.end-next[f.partition], 0)
			c.m.SetLag(c.cfg.Topic, f.partition, lag)
			c.state.SetLag(f.partition, lag)
		}
		if !ready && len(target) == len(partitions) {
			caught := true
			for p, end := range target {
				caught = caught && next[p] >= end
			}
			if caught {
				ready = true
				c.onReady()
			}
		}
	}
}

// fetchLoop читает одну партицию и передаёт прочитанное в цикл применения.
func (c *Consumer) fetchLoop(ctx context.Context, partition int, offset int64, out chan<- fetched) {
	for {
		var f fetched
		reset := false
		err := c.retry(ctx, opFetch, partition, offset, func(ctx context.Context) error {
			msgs, end, err := c.src.Fetch(ctx, partition, offset)
			if errors.Is(err, ports.ErrOffsetOutOfRange) && offset > 0 {
				// Топик пересоздали, а том снапшотов остался: читаем с начала,
				// от повторного применения защищает версия артикула.
				ports.Logger(ctx).Error("stored offset is outside the partition, reading from the beginning", "event", "offset_reset",
					"topic", c.cfg.Topic, "partition", partition, "offset", offset)
				offset, reset = 0, true
				msgs, end, err = c.src.Fetch(ctx, partition, offset)
			}
			f = fetched{partition: partition, msgs: msgs, end: end, reset: reset}
			return err
		})
		if err != nil {
			return
		}
		if len(f.msgs) > 0 {
			offset = f.msgs[len(f.msgs)-1].Offset + 1
		}
		select {
		case out <- f:
		case <-ctx.Done():
			return
		}
	}
}

// applyBatch передаёт ядру одним вызовом Apply строки событий микробатча в
// порядке сообщений и новые offset. Неразобранные сообщения уходят в DLQ до
// вызова ядра.
func (c *Consumer) applyBatch(ctx context.Context, batch []fetched, next map[int]int64) error {
	var msgs []ports.Message
	var events []*event.CardUpdated
	var rows []*catalog.Row
	offsets := map[int]int64{}
	for _, f := range batch {
		for _, m := range f.msgs {
			ev, err := c.parse(ctx, m)
			if err != nil {
				return err
			}
			if ev != nil {
				msgs, events, rows = append(msgs, m), append(events, ev), append(rows, apply.Row(ev, c.norm))
			}
			offsets[m.Partition] = m.Offset + 1
		}
	}
	if len(offsets) == 0 {
		return nil
	}
	resp, err := c.applyCore(ctx, rows, offsets)
	if err != nil {
		return err
	}
	appliedAt := time.Now()
	for i, ev := range events {
		res, m := resp.Results[i], msgs[i]
		if res == apply.Applied {
			c.m.ObserveFreshness(appliedAt.Sub(ev.OccurredAt))
			if !ev.Deleted {
				c.m.ObserveNormalized(rows[i].Cells)
			}
		}
		c.m.ConsumerEvent(c.cfg.Topic, string(res))
		ports.Logger(ctx).Info("card event", "event", ports.EventCard, "topic", m.Topic, "partition", m.Partition, "offset", m.Offset,
			"article", ev.Article, "version", ev.Version, "event_id", ev.EventID, "result", string(res), "known_version", resp.KnownVersions[i], "deleted", ev.Deleted)
	}
	maps.Copy(next, offsets)
	return nil
}

// applyCore повторяет Apply до успеха: пропустить микробатч значит потерять
// данные. Недоступное ядро повторяется часто, а отказ по существу само ядро
// не исправит, поэтому там пауза растёт по backoff и лог прореживается.
func (c *Consumer) applyCore(ctx context.Context, rows []*catalog.Row, offsets map[int]int64) (ports.ApplyResult, error) {
	for attempt := 1; ; attempt++ {
		resp, err := c.core.Apply(ctx, rows, offsets)
		if err == nil {
			ports.LogViewSwap(ctx, resp.OverlayRows, resp.Applied, resp.Rows)
			return resp, nil
		}
		if errors.Is(err, ports.ErrNotInitialized) {
			ports.Logger(ctx).Error("core lost its state, reloading", "event", "core_unavailable", "err", err.Error())
			return ports.ApplyResult{}, ErrCoreLost
		}
		if ctx.Err() != nil {
			return ports.ApplyResult{}, ctx.Err()
		}
		if ports.IsCoreRejected(err) {
			if (attempt-1)%coreLogEvery == 0 {
				ports.Logger(ctx).Warn("core rejected the microbatch, retrying", "event", "core_unavailable", "rows", len(rows), "attempt", attempt, "err", err.Error())
			}
			c.sleep(ctx, c.backoff(attempt))
		} else {
			ports.Logger(ctx).Warn("core apply failed, retrying", "event", "core_unavailable", "err", err.Error())
			c.sleep(ctx, coreRetryPause)
		}
		if ctx.Err() != nil {
			return ports.ApplyResult{}, ctx.Err()
		}
	}
}

// parse разбирает сообщение; неразобранное уходит в DLQ, и parse возвращает
// nil без ошибки. Ошибка бывает только при отмене контекста.
func (c *Consumer) parse(ctx context.Context, m ports.Message) (*event.CardUpdated, error) {
	ev, err := event.Parse(m.Value)
	if err == nil {
		return ev, nil
	}
	reason := event.ReasonSchemaViolation
	if pe, ok := errors.AsType[*event.ParseError](err); ok {
		reason = pe.Reason
	}
	if derr := c.toDLQ(ctx, m, reason, err); derr != nil {
		return nil, derr
	}
	c.m.ConsumerEvent(c.cfg.Topic, string(apply.Error))
	ports.Logger(ctx).Warn("message rejected", "event", ports.EventCard, "topic", m.Topic, "partition", m.Partition, "offset", m.Offset,
		"result", string(apply.Error), "reason", reason, "err", err.Error())
	return nil, nil
}

// toDLQ публикует конверт DeadLetter, повторяя до подтверждения брокером.
// Ключ и конверт укладываются в ports.MaxDeadLetterBytes, иначе брокер
// отказывал бы при каждом повторе: тело обрезается, длинный ключ отбрасывается.
func (c *Consumer) toDLQ(ctx context.Context, m ports.Message, reason string, cause error) error {
	key := m.Key
	if len(key) > ports.MaxDeadLetterBytes/2 {
		key = nil
	}
	body, err := event.NewDeadLetter(reason, m.Topic, m.Partition, m.Offset, m.Key, m.Value, cause, time.Now()).Encode(ports.MaxDeadLetterBytes - len(key))
	if err != nil {
		return err
	}
	if err := c.retry(ctx, opDLQPublish, m.Partition, m.Offset, func(ctx context.Context) error { return c.dlq.Publish(ctx, key, body) }); err != nil {
		return err
	}
	c.m.ConsumerDLQ(c.cfg.Topic, reason)
	ports.Logger(ctx).Warn("message sent to dlq", "event", ports.EventDLQ, "topic", m.Topic, "partition", m.Partition, "offset", m.Offset, "reason", reason)
	return nil
}

// Операции брокера для поля op записей retry и recovered (контракт, раздел 5).
const (
	opPartitions = "partitions"  // список партиций топика при старте
	opFetch      = "fetch"       // чтение партиции с заданного offset
	opDLQPublish = "dlq_publish" // публикация конверта в DLQ
)

// retry повторяет операцию брокера до успеха с паузой backoff; после
// MaxAttempts попыток цикл пауз начинается заново. Ошибка бывает только при
// отмене контекста.
func (c *Consumer) retry(ctx context.Context, op string, partition int, offset int64, fn func(context.Context) error) error {
	for attempt := 1; ; attempt++ {
		err := fn(ctx)
		if err == nil {
			c.markSuccess()
			if attempt > 1 {
				ports.Logger(ctx).Info("broker operation recovered after retries", "event", ports.EventRecovered, "op", op, "topic", c.cfg.Topic,
					"partition", partition, "offset", offset, "attempts", attempt-1)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.markFailure()
		c.m.ConsumerRetry(c.cfg.Topic)
		ports.Logger(ctx).Warn("broker operation failed, retrying", "event", ports.EventRetry, "op", op, "topic", c.cfg.Topic, "partition", partition, "offset", offset,
			"attempt", attempt, "err", err.Error())
		c.sleep(ctx, c.backoff(attempt))
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// backoff возвращает паузу после неудачной попытки attempt: equal jitter
// (M. Brooker, "Exponential Backoff And Jitter", AWS Architecture Blog), то
// есть d/2 плюс случайное из [0, d/2]. Случайная часть разводит экземпляры,
// потерявшие брокер одновременно, а нижняя граница d/2, в отличие от full
// jitter, не даёт повторить сразу после отказа.
func (c *Consumer) backoff(attempt int) time.Duration {
	d := min(c.cfg.RetryBase, maxRetryPause)
	for range (attempt - 1) % c.cfg.MaxAttempts {
		if d >= maxRetryPause/2 {
			d = maxRetryPause
			break
		}
		d *= 2
	}
	half := d / 2
	return half + time.Duration(c.randN(int64(d-half)+1))
}

func (c *Consumer) markSuccess() {
	c.lastSuccess.Store(new(time.Now()))
	c.state.SetKafka(true)
}

// markFailure переводит брокер в down, только если операции не удаются
// дольше downAfter: единичная ошибка health не меняет.
func (c *Consumer) markFailure() {
	if time.Since(*c.lastSuccess.Load()) >= c.downAfter {
		c.state.SetKafka(false)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
