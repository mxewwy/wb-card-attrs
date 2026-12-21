package contract

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 16 poison_to_dlq, этап 3: обрезанный JSON и нарушение схемы уходят
// в DLQ, следующее валидное событие применяется.
func s16PoisonToDLQ(ctx context.Context, e *Env) error {
	const a = 30000331
	key := strconv.Itoa(a)
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	dlq0, err := e.Broker.EndOffsets(ctx, ports.TopicDLQ, 1)
	if err != nil {
		return err
	}
	truncated := []byte(`{"event_id": "x"`)
	_, ev := cardEvent(a, 2, dataset.WeightCard(a, 2))
	badArticle := ev.JSONArticle("abc")
	valid, _ := cardEvent(a, 2, dataset.WeightCard(a, 2))
	acks, err := e.publish(ctx, ports.Message{Key: key, Value: truncated}, ports.Message{Key: key, Value: badArticle}, valid)
	if err != nil {
		return err
	}
	letters, err := e.newDeadLetters(ctx, dlq0[0], 2, 10*time.Second)
	if err != nil {
		return err
	}
	if err := matchLetter(letters, acks[0], "invalid_json", truncated); err != nil {
		return err
	}
	if err := matchLetter(letters, acks[1], "schema_violation", badArticle); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, a, 2, applyTimeout); err != nil {
		return fmt.Errorf("событие после отравленных сообщений не применено: %w", err)
	}
	deltas := append(eventDeltas(1, 0, 0, 2),
		metrics.Inc(1, "consumer_dlq_total", "reason", "invalid_json"), metrics.Inc(1, "consumer_dlq_total", "reason", "schema_violation"),
		metrics.Inc(0, "consumer_dlq_total", "reason", "unknown_schema_version"), metrics.Inc(0, "consumer_retries_total"))
	if err := e.expectDeltas(ctx, m0, 5*time.Second, deltas...); err != nil {
		return err
	}
	end, err := e.Broker.EndOffsets(ctx, ports.TopicDLQ, 1)
	if err != nil {
		return fmt.Errorf("конечный offset %s: %w", ports.TopicDLQ, err)
	}
	if end[0]-dlq0[0] != 2 {
		return fmt.Errorf("в %s %d новых конвертов, ожидалось ровно 2", ports.TopicDLQ, end[0]-dlq0[0])
	}
	if _, err := e.health200(ctx, "после отравленных сообщений"); err != nil {
		return err
	}
	for _, ak := range acks[:2] {
		if err := e.waitLog(ctx, 5*time.Second, "dlq", func(rec map[string]any) bool {
			p, okP := rec["partition"].(float64)
			o, okO := rec["offset"].(float64)
			_, okR := rec["reason"]
			return okP && okO && okR && int(p) == ak.Partition && int64(o) == ak.Offset
		}); err != nil {
			return fmt.Errorf("в логе нет записи event: dlq с partition %d, offset %d и reason: %w", ak.Partition, ak.Offset, err)
		}
	}
	return nil
}
