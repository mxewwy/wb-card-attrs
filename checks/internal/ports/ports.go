// Package ports описывает, как проверки видят сервис снаружи: HTTP API и
// метрики, брокер, контейнеры с логом, том снапшотов, fault injection,
// нагрузку. Реализации лежат в adapters.
package ports

import (
	"context"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
)

// Имена и адреса из контракта, разделы 1-3.
const (
	TopicUpdated    = "card-events"
	TopicDLQ        = "card-events.dlq"
	TopicPartitions = 3
	BatchRoute      = "/v1/attrs/batch"
)

// Variant читается из api/variants.json.
type Variant struct {
	ID       int    `json:"id"`
	BatchMax int    `json:"batch_max"`
	Parts    int    `json:"partitions"`          // PARTITIONS
	Keep     int    `json:"snapshot_keep"`       // SNAPSHOT_KEEP
	Override string `json:"resolve_specs_first"` // ключ с переопределённым правилом конфликта
}

// Header в Response хранит первое значение каждого заголовка по
// каноническому имени.
type Response struct {
	Status  int
	Body    []byte
	Header  map[string]string
	Elapsed time.Duration
}

// Health повторяет тело ответа /health.
type Health struct {
	Status   string          `json:"status"`
	Snapshot *SnapshotHealth `json:"snapshot"`
	Consumer *ConsumerHealth `json:"consumer"`
	Kafka    string          `json:"kafka"`
}

type SnapshotHealth struct {
	Version    int64    `json:"version"`
	AgeSeconds *float64 `json:"age_seconds"`
}

type ConsumerHealth struct {
	Lag *int64 `json:"lag"`
}

// ArticleState повторяет тело ответа GET /v1/articles/{article}/state. Типы
// значений ячеек проверяет сценарий.
type ArticleState struct {
	Article   int64           `json:"article"`
	Version   int             `json:"version"`
	UpdatedAt string          `json:"updated_at"`
	Source    string          `json:"source"`
	Cells     map[string]Cell `json:"cells"`
}

// Batch раскодирован по ячейкам на позицию.
type Batch struct {
	Articles []int64
	NotFound []int
	Encs     map[string]string // кодировка колонки каждого ключа ответа
	Rows     []Cells           // nil для позиций из not_found
	Raw      Response
}

// Service ходит в HTTP API сервиса.
type Service interface {
	Get(ctx context.Context, path string) (Response, error)
	// Post отправляет тело: []byte и string как есть, остальное в JSON.
	Post(ctx context.Context, path string, body any, header map[string]string) (Response, error)
	// Health возвращает код и тело /health; ошибка означает отказ соединения.
	Health(ctx context.Context) (int, Health, error)
	// Batch отправляет батч и раскодирует ответ 200 с проверкой формы колонок.
	// keys == nil это батч по умолчанию.
	Batch(ctx context.Context, articles []int64, keys []string) (*Batch, error)
	// State возвращает состояние артикула; found == false при 404 not_found.
	State(ctx context.Context, article int64) (st ArticleState, found bool, err error)
	// ErrorCode возвращает error.code тела ошибки API и число error.details.
	ErrorCode(body []byte) (code string, details int)
	// Metrics читает GET /metrics.
	Metrics(ctx context.Context) (metrics.Metrics, error)
}

type Message struct {
	Key   string
	Value []byte
}

// Ack подтверждает публикацию сообщения.
type Ack struct {
	Partition int
	Offset    int64
}

// Broker обращается к Kafka проверочного окружения снаружи compose.
type Broker interface {
	// Publish публикует сообщения в card-events и возвращает подтверждения в
	// порядке сообщений; ключ задаёт партицию.
	Publish(ctx context.Context, msgs ...Message) ([]Ack, error)
	// EndOffsets возвращает конечные offset партиций топика.
	EndOffsets(ctx context.Context, topic string, partitions int) (map[int]int64, error)
	// ReadDLQ читает сообщения card-events.dlq с offset from до to, не включая to.
	ReadDLQ(ctx context.Context, from, to int64) ([][]byte, error)
}

// Containers управляет контейнерами проверочного окружения.
type Containers interface {
	// Stop останавливает сервис compose; grace это пауза на SIGTERM, 0 это
	// пауза compose по умолчанию.
	Stop(ctx context.Context, service string, grace time.Duration) error
	Start(ctx context.Context, service string) error
	// StartedAt возвращает время запуска контейнера сервиса.
	StartedAt(ctx context.Context, service string) (string, error)
	// ExitCode возвращает код завершения остановленного контейнера сервиса.
	ExitCode(ctx context.Context, service string) (int, error)
	// Records возвращает записи JSON лога шлюза с заданным event; строки не в
	// формате JSON пропускаются.
	Records(ctx context.Context, event string) ([]map[string]any, error)
}

// Snapshots показывает том снапшотов обеим проверкам.
type Snapshots interface {
	// Tree возвращает каталоги верхнего уровня с их файлами; вложенные каталоги
	// и файлы верхнего уровня пропускаются.
	Tree(ctx context.Context) (map[string]map[string][]byte, error)
	// Put записывает байт b по смещению off файла dir/name, не меняя длину.
	Put(ctx context.Context, dir, name string, off int, b byte) error
}

// Faults вносит отказы между шлюзом и брокером: toxic на прокси kafka.
type Faults interface {
	// Ready проверяет доступность прокси и снимает с него все toxic.
	Ready(ctx context.Context) error
	Add(ctx context.Context, name, typ, stream string, attrs map[string]any) error
	// Delete снимает toxic; отсутствующий toxic не ошибка.
	Delete(ctx context.Context, name string) error
}

// LoadSummary подводит итог внешнего генератора нагрузки.
type LoadSummary struct {
	P95      float64 // мс
	Failed   float64 // доля неуспешных запросов
	Requests float64
}

// Load даёт нагрузку сценария 21 внешним генератором.
type Load interface {
	// Available сообщает, что генератор и его сценарий есть.
	Available() bool
	// Script возвращает путь сценария генератора для отчёта.
	Script() string
	Run(ctx context.Context) (LoadSummary, error)
}
