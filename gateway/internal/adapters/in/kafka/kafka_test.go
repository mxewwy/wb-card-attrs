package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	kafkaout "example.com/card-attrs/gateway/internal/adapters/out/kafka"
	"example.com/card-attrs/gateway/internal/ports"
)

// Интеграционный тест адаптера: нужен живой брокер. Запуск:
//
//	KAFKA_TEST_BROKERS=localhost:9092 go test ./gateway/internal/adapters/in/kafka/
//
// Без переменной тест пропускается.
func brokers(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("KAFKA_TEST_BROKERS")
	if v == "" {
		t.Skip("KAFKA_TEST_BROKERS не задана: интеграционный тест адаптера Kafka пропущен")
	}
	return strings.Split(v, ",")
}

func createTopic(t *testing.T, addrs []string, name string, partitions int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	admin := &kafkago.Client{Addr: kafkago.TCP(addrs...), Timeout: 10 * time.Second}
	resp, err := admin.CreateTopics(ctx, &kafkago.CreateTopicsRequest{
		Topics: []kafkago.TopicConfig{{Topic: name, NumPartitions: partitions, ReplicationFactor: 1}},
	})
	if err != nil {
		t.Fatalf("создание топика %s: %v", name, err)
	}
	if terr := resp.Errors[name]; terr != nil {
		t.Fatalf("создание топика %s: %v", name, terr)
	}
	// Метаданные нового топика доходят до брокера не мгновенно.
	c := New(addrs, name)
	defer c.Close()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		if ids, err := c.Partitions(ctx); err == nil && len(ids) == partitions {
			return
		}
	}
	t.Fatalf("топик %s не появился в метаданных", name)
}

func TestClientAgainstBroker(t *testing.T) {
	addrs := brokers(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	topic, dlqTopic := "kafkax.test."+suffix, "kafkax.test.dlq."+suffix
	createTopic(t, addrs, topic, 3)
	createTopic(t, addrs, dlqTopic, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	c := New(addrs, topic)
	defer c.Close()
	ids, err := c.Partitions(ctx)
	if err != nil || len(ids) != 3 {
		t.Fatalf("партиции: %v, %v", ids, err)
	}

	// Пустая партиция: пустой ответ после ожидания и конечный offset 0.
	start := time.Now()
	msgs, end, err := c.Fetch(ctx, 0, 0)
	if err != nil || len(msgs) != 0 || end != 0 {
		t.Fatalf("чтение пустой партиции: %d сообщений, end %d, %v", len(msgs), end, err)
	}
	if waited := time.Since(start); waited > 3*time.Second {
		t.Errorf("чтение пустой партиции заняло %v", waited)
	}

	w := &kafkago.Writer{Addr: kafkago.TCP(addrs...), Topic: topic, Balancer: kafkago.BalancerFunc(func(kafkago.Message, ...int) int { return 1 }), RequiredAcks: kafkago.RequireAll}
	defer w.Close()
	var batch []kafkago.Message
	for i := range 5 {
		batch = append(batch, kafkago.Message{Key: []byte("30000301"), Value: []byte(fmt.Sprintf(`{"n":%d}`, i))})
	}
	batch = append(batch, kafkago.Message{Value: []byte("no key")})
	if err := w.WriteMessages(ctx, batch...); err != nil {
		t.Fatalf("публикация: %v", err)
	}

	msgs, end, err = c.Fetch(ctx, 1, 0)
	if err != nil || len(msgs) != 6 || end != 6 {
		t.Fatalf("чтение с начала: %d сообщений, end %d, %v", len(msgs), end, err)
	}
	for i, m := range msgs {
		if m.Offset != int64(i) || m.Partition != 1 || m.Topic != topic {
			t.Errorf("сообщение %d: %+v", i, m)
		}
	}
	if string(msgs[0].Key) != "30000301" || string(msgs[3].Value) != `{"n":3}` || msgs[5].Key != nil || string(msgs[5].Value) != "no key" {
		t.Errorf("ключи и тела: %q %q %q", msgs[0].Key, msgs[3].Value, msgs[5].Value)
	}
	// Чтение с середины: сообщения до запрошенного offset отброшены, хотя брокер отдаёт пакет целиком.
	msgs, end, err = c.Fetch(ctx, 1, 4)
	if err != nil || len(msgs) != 2 || msgs[0].Offset != 4 || end != 6 {
		t.Fatalf("чтение с offset 4: %+v, end %d, %v", msgs, end, err)
	}
	if msgs, end, err = c.Fetch(ctx, 1, 6); err != nil || len(msgs) != 0 || end != 6 {
		t.Fatalf("чтение с конца: %d сообщений, end %d, %v", len(msgs), end, err)
	}

	if _, _, err = c.Fetch(ctx, 1, 100); !errors.Is(err, ports.ErrOffsetOutOfRange) {
		t.Errorf("чтение за концом партиции: %v, ожидалась ErrOffsetOutOfRange", err)
	}

	// Первый коммит в кластере создаёт служебный топик группы, координатор появляется не сразу.
	var commitErr error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if commitErr = c.CommitOffsets(ctx, "kafkax-test-"+suffix, map[int]int64{0: 0, 1: 6, 2: 0}); commitErr == nil {
			break
		}
	}
	if commitErr != nil {
		t.Errorf("коммит offset группы: %v", commitErr)
	}

	dlq := kafkaout.NewDLQ(addrs, dlqTopic)
	defer dlq.Close()
	if err := dlq.Publish(ctx, []byte("30000331"), []byte(`{"reason":"invalid_json"}`)); err != nil {
		t.Fatalf("публикация в DLQ: %v", err)
	}
	if err := dlq.Publish(ctx, nil, []byte(`{"reason":"schema_violation"}`)); err != nil {
		t.Fatalf("публикация в DLQ без ключа: %v", err)
	}
	d := New(addrs, dlqTopic)
	defer d.Close()
	msgs, end, err = d.Fetch(ctx, 0, 0)
	if err != nil || len(msgs) != 2 || end != 2 || string(msgs[0].Value) != `{"reason":"invalid_json"}` {
		t.Fatalf("чтение DLQ: %+v, end %d, %v", msgs, end, err)
	}

	missing := New(addrs, "kafkax.test.missing."+suffix)
	defer missing.Close()
	if _, err := missing.Partitions(ctx); err == nil {
		t.Error("для несуществующего топика ожидалась ошибка: топик создаёт окружение, а не сервис")
	}
}

func TestClientWithoutBroker(t *testing.T) {
	c := New([]string{"127.0.0.1:1"}, "card-events")
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := c.Partitions(ctx); err == nil {
		t.Error("без брокера запрос партиций должен возвращать ошибку")
	}
	if _, _, err := c.Fetch(ctx, 0, 0); err == nil {
		t.Error("без брокера чтение должно возвращать ошибку")
	}
	if err := c.CommitOffsets(ctx, "g", map[int]int64{0: 1}); err == nil {
		t.Error("без брокера коммит должен возвращать ошибку")
	}
	dlq := kafkaout.NewDLQ([]string{"127.0.0.1:1"}, "card-events.dlq")
	defer dlq.Close()
	if err := dlq.Publish(ctx, nil, []byte("x")); err == nil {
		t.Error("без брокера публикация в DLQ должна возвращать ошибку")
	}
}
