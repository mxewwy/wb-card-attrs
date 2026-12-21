// Package kafka реализует ports.DeadLetter на kafka-go.
package kafka

import (
	"context"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"example.com/card-attrs/gateway/internal/ports"
)

// requestTimeout ограничивает один запрос к брокеру, как во входящем адаптере.
const requestTimeout = 5 * time.Second

// DLQ публикует конверты в топик мёртвых сообщений.
type DLQ struct {
	w *kafkago.Writer
}

var _ ports.DeadLetter = (*DLQ)(nil)

// NewDLQ создаёт публикатор. Запись синхронная, с подтверждением всех реплик
// и без внутренних повторов: повторяет и считает попытки консьюмер. Размер
// сообщения ограничивает ports.MaxDeadLetterBytes.
func NewDLQ(brokers []string, topic string) *DLQ {
	return &DLQ{w: &kafkago.Writer{
		Addr:         kafkago.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireAll,
		MaxAttempts:  1,
		BatchTimeout: 5 * time.Millisecond,
		WriteTimeout: requestTimeout,
		ReadTimeout:  requestTimeout,
	}}
}

// Publish реализует ports.DeadLetter.
func (d *DLQ) Publish(ctx context.Context, key, value []byte) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return d.w.WriteMessages(ctx, kafkago.Message{Key: key, Value: value})
}

// Close закрывает writer.
func (d *DLQ) Close() error { return d.w.Close() }
