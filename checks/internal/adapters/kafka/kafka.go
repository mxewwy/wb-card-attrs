// Package kafka публикует события в card-events мимо шлюза, читает конечные
// offset и DLQ.
package kafka

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/segmentio/kafka-go"

	"example.com/card-attrs/checks/internal/ports"
)

// Broker ходит в Kafka по адресу Addr.
type Broker struct {
	Addr   string
	Client *kafka.Client
}

var _ ports.Broker = (*Broker)(nil)

// New возвращает брокер с таймаутом запросов 10 секунд.
func New(addr string) *Broker {
	return &Broker{Addr: addr, Client: &kafka.Client{Addr: kafka.TCP(addr), Timeout: 10 * time.Second}}
}

// PartitionOf выбирает партицию по ключу: FNV-1a по модулю числа партиций,
// так события артикула сохраняют порядок.
func PartitionOf(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % ports.TopicPartitions)
}

// Publish публикует сообщения в card-events. Сообщения одной партиции уходят
// одним запросом в исходном порядке.
func (b *Broker) Publish(ctx context.Context, msgs ...ports.Message) ([]ports.Ack, error) {
	acks := make([]ports.Ack, len(msgs))
	byPart := map[int][]int{}
	for i, m := range msgs {
		p := PartitionOf(m.Key)
		byPart[p] = append(byPart[p], i)
	}
	now := time.Now()
	for p, idx := range byPart {
		recs := make([]kafka.Record, len(idx))
		for j, i := range idx {
			recs[j] = kafka.Record{Time: now, Key: kafka.NewBytes([]byte(msgs[i].Key)), Value: kafka.NewBytes(msgs[i].Value)}
		}
		resp, err := b.Client.Produce(ctx, &kafka.ProduceRequest{Topic: ports.TopicUpdated, Partition: p, RequiredAcks: kafka.RequireAll, Records: kafka.NewRecordReader(recs...)})
		if err != nil {
			return nil, fmt.Errorf("публикация в %s[%d]: %w", ports.TopicUpdated, p, err)
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("публикация в %s[%d]: %w", ports.TopicUpdated, p, resp.Error)
		}
		for j, i := range idx {
			acks[i] = ports.Ack{Partition: p, Offset: resp.BaseOffset + int64(j)}
		}
	}
	return acks, nil
}

func (b *Broker) EndOffsets(ctx context.Context, topic string, partitions int) (map[int]int64, error) {
	reqs := make([]kafka.OffsetRequest, partitions)
	for p := range reqs {
		reqs[p] = kafka.LastOffsetOf(p)
	}
	resp, err := b.Client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{topic: reqs}})
	if err != nil {
		return nil, fmt.Errorf("offset топика %s: %w", topic, err)
	}
	out := map[int]int64{}
	for _, po := range resp.Topics[topic] {
		if po.Error != nil {
			return nil, fmt.Errorf("offset топика %s[%d]: %w", topic, po.Partition, po.Error)
		}
		out[po.Partition] = po.LastOffset
	}
	if len(out) != partitions {
		return nil, fmt.Errorf("топик %s: получены offset %d партиций, ожидалось %d", topic, len(out), partitions)
	}
	return out, nil
}

func (b *Broker) ReadDLQ(ctx context.Context, from, to int64) ([][]byte, error) {
	if to <= from {
		return nil, nil
	}
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{b.Addr}, Topic: ports.TopicDLQ, Partition: 0, MinBytes: 1, MaxBytes: 10e6, MaxWait: 250 * time.Millisecond})
	defer r.Close()
	if err := r.SetOffset(from); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var out [][]byte
	for int64(len(out)) < to-from {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return nil, fmt.Errorf("чтение %s: %w", ports.TopicDLQ, err)
		}
		out = append(out, m.Value)
	}
	return out, nil
}
