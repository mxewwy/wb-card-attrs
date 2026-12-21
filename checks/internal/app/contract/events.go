package contract

// События скрипта и конверты DLQ: контракт, разделы 3 и 6.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
	"uuid"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Пороги сценариев 13-18 и 25-27: контракт, раздел 6. Зависят от машины проверки.
const (
	applyTimeout      = 5 * time.Second        // "дождаться применения"
	offlineBatchMax   = 100 * time.Millisecond // батч при недоступном или медленном брокере
	degradedWithin    = 15 * time.Second       // /health degraded после остановки брокера или toxic
	brokerBackWithin  = 60 * time.Second       // status: ok после старта брокера, сценарий 25
	outageBackWithin  = 30 * time.Second       // status: ok после снятия reset_peer, сценарий 27
	recoverApply      = 30 * time.Second       // событие применено после восстановления, сценарии 25 и 27
	latencyToxicMS    = 1000                   // toxic latency сценария 26
	latencyToxicApply = 15 * time.Second       // событие применено под toxic latency
	outageWindow      = 20 * time.Second       // длительность reset_peer в сценарии 27
	stopWithin        = 10 * time.Second       // остановка сервиса по SIGTERM
	readyWithin       = 60 * time.Second       // готовность после start app
)

// publish публикует сообщения в card-events и возвращает подтверждения в
// порядке сообщений.
func (e *Env) publish(ctx context.Context, msgs ...ports.Message) ([]ports.Ack, error) {
	e.published = true
	return e.Broker.Publish(ctx, msgs...)
}

// evOpt меняет тело события перед публикацией.
type evOpt func(*dataset.Event)

func schemaV(v int) evOpt     { return func(ev *dataset.Event) { ev.SchemaVersion = v } }
func deleted(v bool) evOpt    { return func(ev *dataset.Event) { ev.Deleted = &v } }
func occurred(t string) evOpt { return func(ev *dataset.Event) { ev.OccurredAt = t } }

// cardEvent собирает сообщение CardUpdated с новым event_id; ключ это артикул.
func cardEvent(article int64, version int, c dataset.Card, opts ...evOpt) (ports.Message, dataset.Event) {
	ev := c.Event(article, int64(version), eventTime(0))
	ev.EventID = uuid.NewV4().String()
	for _, o := range opts {
		o(&ev)
	}
	return ports.Message{Key: strconv.FormatInt(article, 10), Value: ev.JSON()}, ev
}

// publishWeight публикует событие "обычная карточка с изменённым весом".
func (e *Env) publishWeight(ctx context.Context, article int64, version int, weight float64, opts ...evOpt) (dataset.Event, error) {
	m, ev := cardEvent(article, version, dataset.WeightCard(article, weight), opts...)
	_, err := e.publish(ctx, m)
	return ev, err
}

// deadLetter повторяет схему DeadLetter из api/events.schema.json; указатели отличают пропущенное поле от нулевого.
type deadLetter struct {
	Reason    *string `json:"reason"`
	Topic     *string `json:"topic"`
	Partition *int64  `json:"partition"`
	Offset    *int64  `json:"offset"`
	Payload   *string `json:"payload"`
	FailedAt  *string `json:"failed_at"`
	Key       any     `json:"key"`
	Error     any     `json:"error"`
}

// validate проверяет конверт по схеме DeadLetter.
func (dl deadLetter) validate() error {
	if dl.Reason == nil || dl.Topic == nil || dl.Partition == nil || dl.Offset == nil || dl.Payload == nil || dl.FailedAt == nil {
		return errors.New("нет обязательного поля из набора reason, topic, partition, offset, payload, failed_at")
	}
	switch *dl.Reason {
	case "invalid_json", "schema_violation", "unknown_schema_version":
	default:
		return fmt.Errorf("reason %q вне набора схемы", *dl.Reason)
	}
	if *dl.Partition < 0 || *dl.Offset < 0 {
		return fmt.Errorf("partition %d или offset %d меньше нуля", *dl.Partition, *dl.Offset)
	}
	if _, err := time.Parse(time.RFC3339Nano, *dl.FailedAt); err != nil {
		return fmt.Errorf("failed_at %q не в формате RFC 3339", *dl.FailedAt)
	}
	if dl.Key != nil {
		if _, ok := dl.Key.(string); !ok {
			return fmt.Errorf("key должен быть строкой или null: %v", dl.Key)
		}
	}
	if dl.Error != nil {
		if _, ok := dl.Error.(string); !ok {
			return fmt.Errorf("error должен быть строкой: %v", dl.Error)
		}
	}
	return nil
}

// newDeadLetters ждёт n новых конвертов DLQ после offset from и возвращает
// все новые; лишние проверяет вызывающий сценарий.
func (e *Env) newDeadLetters(ctx context.Context, from int64, n int, timeout time.Duration) ([]deadLetter, error) {
	var end int64
	if err := poll(ctx, timeout, 200*time.Millisecond, func() (bool, error) {
		offs, err := e.Broker.EndOffsets(ctx, ports.TopicDLQ, 1)
		if err != nil {
			return false, err
		}
		end = offs[0]
		return end-from >= int64(n), nil
	}); err != nil {
		return nil, fmt.Errorf("в %s за %v появилось %d конвертов, ожидалось %d", ports.TopicDLQ, timeout, end-from, n)
	}
	raw, err := e.Broker.ReadDLQ(ctx, from, end)
	if err != nil {
		return nil, err
	}
	out := make([]deadLetter, len(raw))
	for i, b := range raw {
		if err := json.Unmarshal(b, &out[i]); err != nil {
			return nil, fmt.Errorf("конверт DLQ не разбирается: %w: %.200s", err, b)
		}
		if err := out[i].validate(); err != nil {
			return nil, fmt.Errorf("конверт DLQ не проходит схему DeadLetter: %w: %.200s", err, b)
		}
	}
	return out, nil
}

// matchLetter ищет конверт для сообщения с подтверждением a и проверяет его поля.
func matchLetter(letters []deadLetter, a ports.Ack, reason string, payload []byte) error {
	for _, dl := range letters {
		if *dl.Partition != int64(a.Partition) || *dl.Offset != a.Offset {
			continue
		}
		if *dl.Reason != reason || *dl.Topic != ports.TopicUpdated {
			return fmt.Errorf("конверт для %s[%d]@%d: reason %q, topic %q; ожидались %q и %q", ports.TopicUpdated, a.Partition, a.Offset, *dl.Reason, *dl.Topic, reason, ports.TopicUpdated)
		}
		got, err := base64.StdEncoding.DecodeString(*dl.Payload)
		if err != nil || string(got) != string(payload) {
			return fmt.Errorf("конверт для %s[%d]@%d: payload после base64 не равен исходному телу", ports.TopicUpdated, a.Partition, a.Offset)
		}
		return nil
	}
	return fmt.Errorf("в DLQ нет конверта с partition %d и offset %d (reason %s)", a.Partition, a.Offset, reason)
}
