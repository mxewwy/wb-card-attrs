package ports

import (
	"context"
	"errors"
)

// Message не привязан к клиентской библиотеке брокера.
type Message struct {
	Topic     string
	Partition int
	Offset    int64
	Key       []byte
	Value     []byte
}

// EventSource читает топик обновлений. Позиция чтения хранится в ядре и
// манифесте снапшота, а не в offset группы.
type EventSource interface {
	// Partitions возвращает номера партиций топика.
	Partitions(ctx context.Context) ([]int, error)
	// Fetch возвращает сообщения партиции начиная с offset и конечный offset
	// партиции (offset следующего записанного сообщения). Без новых сообщений
	// возвращает пустой список после короткого ожидания.
	Fetch(ctx context.Context, partition int, offset int64) (msgs []Message, end int64, err error)
}

// ErrOffsetOutOfRange возвращает EventSource.Fetch, если запрошенного offset в
// партиции нет: топик пересоздан, а снапшот остался от прежнего.
var ErrOffsetOutOfRange = errors.New("offset is out of range")

// MaxDeadLetterBytes ограничивает сообщение DLQ, ключ и конверт вместе: брокер
// по умолчанию принимает до 1048588 байт (message.max.bytes), writer kafka-go
// до 1 МиБ, остаток уходит на заголовки. Тело в base64 на треть длиннее
// исходного, поэтому event.DeadLetter.Encode его обрезает.
const MaxDeadLetterBytes = 1_000_000

// DeadLetter публикует конверт в топик мёртвых сообщений и возвращает
// управление после подтверждения брокером.
type DeadLetter interface {
	Publish(ctx context.Context, key, value []byte) error
}
