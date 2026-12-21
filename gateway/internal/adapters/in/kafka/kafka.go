// Package kafka реализует ports.EventSource на kafka-go: чтение партиции с
// заданного offset без consumer group и коммит offset группы для мониторинга.
//
// Чтение идёт через kafkago.Client.Fetch, а не Reader: позицию ведёт сам
// сервис, а ошибки брокера консьюмер должен видеть, чтобы повторять и считать их.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"example.com/card-attrs/gateway/internal/ports"
)

// maxWait брокер держит пустой запрос чтения, от него зависит частота
// обновления отставания. requestTimeout ограничивает запрос целиком: за это
// время сервис замечает зависший брокер.
const (
	maxWait        = 500 * time.Millisecond
	requestTimeout = 5 * time.Second
	fetchMaxBytes  = 4 << 20
)

// Client читает топик обновлений и коммитит offset.
type Client struct {
	client    *kafkago.Client
	transport *kafkago.Transport
	topic     string
}

// New создаёт клиент для топика обновлений.
func New(brokers []string, topic string) *Client {
	tr := &kafkago.Transport{DialTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second, MetadataTTL: 5 * time.Second}
	return &Client{
		client:    &kafkago.Client{Addr: kafkago.TCP(brokers...), Timeout: requestTimeout, Transport: tr},
		transport: tr,
		topic:     topic,
	}
}

// Partitions реализует ports.EventSource. Топик создаёт окружение: пока его
// нет, консьюмер повторяет запрос.
func (c *Client) Partitions(ctx context.Context) ([]int, error) {
	resp, err := c.client.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{c.topic}})
	if err != nil {
		return nil, err
	}
	for _, t := range resp.Topics {
		if t.Name != c.topic {
			continue
		}
		if t.Error != nil {
			return nil, fmt.Errorf("topic %s: %w", c.topic, t.Error)
		}
		ids := make([]int, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			ids = append(ids, p.ID)
		}
		return ids, nil
	}
	return nil, fmt.Errorf("topic %s: not found in metadata", c.topic)
}

// Fetch реализует ports.EventSource; end это high watermark партиции.
func (c *Client) Fetch(ctx context.Context, partition int, offset int64) ([]ports.Message, int64, error) {
	resp, err := c.client.Fetch(ctx, &kafkago.FetchRequest{
		Topic: c.topic, Partition: partition, Offset: offset,
		MinBytes: 1, MaxBytes: fetchMaxBytes, MaxWait: maxWait,
	})
	if err != nil {
		return nil, 0, err
	}
	if errors.Is(resp.Error, kafkago.OffsetOutOfRange) {
		return nil, 0, fmt.Errorf("%w: partition %d, offset %d", ports.ErrOffsetOutOfRange, partition, offset)
	}
	if resp.Error != nil {
		return nil, 0, resp.Error
	}
	var msgs []ports.Message
	for {
		rec, err := resp.Records.ReadRecord()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, 0, err
		}
		key, kerr := kafkago.ReadAll(rec.Key)
		value, verr := kafkago.ReadAll(rec.Value)
		if kerr != nil || verr != nil {
			return nil, 0, errors.Join(kerr, verr)
		}
		if rec.Offset < offset {
			continue // брокер отдаёт пакет записей целиком, начало пакета может быть раньше запрошенного offset
		}
		msgs = append(msgs, ports.Message{Topic: c.topic, Partition: partition, Offset: rec.Offset, Key: key, Value: value})
	}
	return msgs, resp.HighWatermark, nil
}

// CommitOffsets записывает offset в consumer group для внешнего мониторинга;
// сервис их не читает.
func (c *Client) CommitOffsets(ctx context.Context, group string, offsets map[int]int64) error {
	commits := make([]kafkago.OffsetCommit, 0, len(offsets))
	for p, off := range offsets {
		commits = append(commits, kafkago.OffsetCommit{Partition: p, Offset: off})
	}
	resp, err := c.client.OffsetCommit(ctx, &kafkago.OffsetCommitRequest{
		GroupID: group, GenerationID: -1,
		Topics: map[string][]kafkago.OffsetCommit{c.topic: commits},
	})
	if err != nil {
		return err
	}
	for _, parts := range resp.Topics {
		for _, p := range parts {
			if p.Error != nil {
				return p.Error
			}
		}
	}
	return nil
}

var _ ports.EventSource = (*Client)(nil)

// Close закрывает соединения клиента.
func (c *Client) Close() { c.transport.CloseIdleConnections() }
