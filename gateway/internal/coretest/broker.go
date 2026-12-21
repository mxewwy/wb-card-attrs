package coretest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"example.com/card-attrs/gateway/internal/adapters/out/logx"
	"example.com/card-attrs/gateway/internal/ports"
)

// Broker держит топик из трёх партиций и DLQ в памяти, реализует
// ports.EventSource и ports.DeadLetter. Сообщения одного ключа попадают в одну
// партицию, как в Kafka.
type Broker struct {
	topic string
	Chunk int // предел сообщений на один Fetch, 0 без предела; задаётся до чтения

	mu        sync.Mutex
	parts     [3][]ports.Message
	dlq       []ports.Message
	failParts int // сколько ближайших Partitions вернут ошибку
	failFetch int
	failDLQ   int
}

// NewBroker создаёт пустой топик.
func NewBroker(topic string) *Broker { return &Broker{topic: topic} }

// Send кладёт сообщение в партицию ключа (ключ это артикул) и возвращает её номер и offset.
func (b *Broker) Send(key string, value []byte) (partition int, offset int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, _ := strconv.Atoi(key)
	partition = n % len(b.parts)
	offset = int64(len(b.parts[partition]))
	b.parts[partition] = append(b.parts[partition], ports.Message{Topic: b.topic, Partition: partition, Offset: offset, Key: []byte(key), Value: value})
	return partition, offset
}

// Fail задаёт, сколько ближайших вызовов Partitions, Fetch и Publish вернут ошибку.
func (b *Broker) Fail(partitions, fetch, dlq int) {
	b.mu.Lock()
	b.failParts, b.failFetch, b.failDLQ = partitions, fetch, dlq
	b.mu.Unlock()
}

// Ends возвращает конечные offset партиций.
func (b *Broker) Ends() map[int]int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := map[int]int64{}
	for p := range b.parts {
		out[p] = int64(len(b.parts[p]))
	}
	return out
}

// Letters возвращает сообщения, опубликованные в DLQ.
func (b *Broker) Letters() []ports.Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]ports.Message(nil), b.dlq...)
}

// fail тратит одну ошибку из счётчика n.
func (b *Broker) fail(n *int, msg string) error {
	if *n == 0 {
		return nil
	}
	*n--
	return errors.New(msg)
}

func (b *Broker) Partitions(context.Context) ([]int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fail(&b.failParts, "broker unavailable"); err != nil {
		return nil, err
	}
	return []int{0, 1, 2}, nil
}

func (b *Broker) Fetch(ctx context.Context, partition int, offset int64) ([]ports.Message, int64, error) {
	b.mu.Lock()
	log := b.parts[partition]
	end := int64(len(log))
	err := b.fail(&b.failFetch, "connection reset by peer")
	if err == nil && offset > end {
		err = fmt.Errorf("%w: partition %d", ports.ErrOffsetOutOfRange, partition)
	}
	b.mu.Unlock()
	if err != nil {
		return nil, 0, err
	}
	msgs := log[min(offset, end):]
	if b.Chunk > 0 && len(msgs) > b.Chunk {
		msgs = msgs[:b.Chunk]
	}
	if len(msgs) == 0 {
		select { // ожидание новых сообщений, как MaxWait у брокера
		case <-time.After(2 * time.Millisecond):
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return msgs, end, nil
}

func (b *Broker) Publish(_ context.Context, key, value []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fail(&b.failDLQ, "dlq unavailable"); err != nil {
		return err
	}
	b.dlq = append(b.dlq, ports.Message{Key: key, Value: value})
	return nil
}

// Logs собирает записи лога теста; методы безопасны для параллельного вызова.
type Logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *Logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *Logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// Ctx кладёт в ctx логгер формата logx, который пишет в l, как точка входа.
func (l *Logs) Ctx(ctx context.Context) context.Context {
	return ports.WithLogger(ctx, logx.New(l, "info"))
}

// WaitFor ждёт cond до 5 секунд и при неудаче печатает конец лога.
func (l *Logs) WaitFor(tb testing.TB, what string, cond func() bool) {
	tb.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			tail := l.String()
			tb.Fatalf("не дождались: %s\nконец лога:\n%s", what, tail[max(len(tail)-1500, 0):])
		}
	}
}
