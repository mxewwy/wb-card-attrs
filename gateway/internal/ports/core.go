// Package ports описывает интерфейсы ядра, брокера, DLQ и метрик, которые
// вызывают пакеты app. Типов proto/core/v1 здесь нет: их переводит coregrpc.
package ports

import (
	"context"
	"errors"
	"fmt"
	"time"

	"example.com/card-attrs/gateway/internal/domain/apply"
	"example.com/card-attrs/gateway/internal/domain/catalog"
)

// ErrNotInitialized означает, что ядро перезапустилось без каталога и датасет
// нужно загрузить заново.
var ErrNotInitialized = errors.New("core is not initialized")

// ErrProtocolViolation означает, что ответ ядра нарушает core.proto. Такой
// ответ не подменяется значением по умолчанию, а становится отказом ядра.
var ErrProtocolViolation = errors.New("core response violates the protocol")

// CoreError описывает отказ ядра или транспорта до него: такой вызов имеет
// смысл повторить. Rejected истинно, если ядро ответило, но отвергло вызов или
// нарушило протокол, и ложно, если оно недоступно или не ответило в срок.
type CoreError struct {
	Err      error
	Rejected bool
}

func (e *CoreError) Error() string { return e.Err.Error() }
func (e *CoreError) Unwrap() error { return e.Err }

// ProtocolError возвращает отказ ядра для ответа, нарушающего протокол.
func ProtocolError(format string, args ...any) error {
	return &CoreError{Err: fmt.Errorf("%w: %s", ErrProtocolViolation, fmt.Sprintf(format, args...)), Rejected: true}
}

// IsCoreRejected сообщает, что ядро ответило отказом: повтор скорее всего
// получит тот же отказ.
func IsCoreRejected(err error) bool {
	ce, ok := errors.AsType[*CoreError](err)
	return ok && ce.Rejected
}

// IsCoreError сообщает, что ошибка пришла от ядра или транспорта до него.
func IsCoreError(err error) bool {
	if errors.Is(err, ErrNotInitialized) {
		return true
	}
	_, ok := errors.AsType[*CoreError](err)
	return ok
}

// InitResult приходит в ответ на передачу каталога.
type InitResult struct {
	SchemaHash      string
	Loaded          bool // ядро уже держит датасет: перезапустился только шлюз
	Offsets         map[int]int64
	SnapshotVersion int64
	SnapshotAt      time.Time
}

// AttemptResult называет исход попытки загрузить версию снапшота; то же
// значение идёт в label result метрики snapshot_load_total и в запись snapshot_loaded.
type AttemptResult string

// Исходы попытки загрузки.
const (
	AttemptOK             AttemptResult = "ok"
	AttemptCRCMismatch    AttemptResult = "crc_mismatch"
	AttemptSchemaMismatch AttemptResult = "schema_mismatch"
	AttemptMissing        AttemptResult = "missing"
)

// LoadAttempt описывает попытку загрузить одну версию снапшота.
type LoadAttempt struct {
	Version  int64
	Result   AttemptResult
	Duration time.Duration
}

// LoadSnapshotResult перечисляет попытки по версиям; Loaded истинно, если одна из них удалась.
type LoadSnapshotResult struct {
	Loaded    bool
	Version   int64
	Rows      int64
	CreatedAt time.Time
	Offsets   map[int]int64
	Attempts  []LoadAttempt
	Error     string // каталог снапшотов не читается
}

// BootstrapResult подводит итог потока Bootstrap.
type BootstrapResult struct {
	Rows     int64    // артикулов, видимых читателю
	Applied  int64    // строк, попавших в датасет
	Rejected []uint32 // позиции строк потока, проигравших по версии
}

// В Column заполнено одно поле, по кодировке ключа.
type Column struct {
	Dict   *DictColumn
	Num    *NumColumn
	Sparse *SparseColumn
}

// DictColumn хранит словарь и индекс на позицию: -1 для ABSENT и ненайденного
// артикула, -2 для UNPARSED.
type DictColumn struct {
	Dict []string
	Idx  []int32
}

// NumColumn хранит значение и признак PRESENT на позицию и возрастающий список
// позиций UNPARSED.
type NumColumn struct {
	Val      []float64
	Valid    []bool
	Unparsed []uint32
}

// SparseColumn перечисляет только позиции PRESENT со значениями и позиции UNPARSED.
type SparseColumn struct {
	Present  []uint32
	Value    []string
	Unparsed []uint32
}

// LookupResult собран из одного представления датасета.
type LookupResult struct {
	NotFound []uint32 // позиции ненайденных и удалённых артикулов по возрастанию
	Columns  []Column // по одной на ключ запроса в порядке запроса
}

// Source говорит, в каком слое хранения лежит строка артикула: base или overlay.
type Source string

// StateResult отвечает на запрос состояния одного артикула.
type StateResult struct {
	Found     bool
	Version   int64
	UpdatedAt time.Time
	Source    Source
	Cells     []catalog.Cell // по ключам каталога в порядке Init
}

// ApplyResult содержит решение ядра по каждой строке микробатча.
type ApplyResult struct {
	Results       []apply.Result // applied, duplicate или stale на строку в порядке запроса
	KnownVersions []int64        // версия артикула, известная ядру до строки
	Applied       int64
	Rows          int64
	OverlayRows   int64
}

// WriteSnapshotResult подводит итог записи версии снапшота.
type WriteSnapshotResult struct {
	Version     int64
	Rows        int64
	Files       int64
	Offsets     map[int]int64
	Duration    time.Duration
	Rebased     bool // overlay перенесён в базу
	DatasetRows int64
	OverlayRows int64
}

// ColumnBytes считает байты базы по одной колонке.
type ColumnBytes struct {
	Column string
	Bytes  int64
}

// Stats считает ядро; шлюз только отдаёт их в /metrics.
type Stats struct {
	Ready          bool // ядро получило каталог и загрузило датасет
	DatasetRows    int64
	OverlayRows    int64
	BaseRows       int64
	ColumnBytes    []ColumnBytes
	ViewSwapsTotal uint64
	Offsets        map[int]int64
}

// CoreApplier передаёт ядру строки микробатча в порядке сообщений и новые
// offset партиций. Реализация проверяет форму ответа ядра по протоколу.
type CoreApplier interface {
	Apply(ctx context.Context, rows []*catalog.Row, offsets map[int]int64) (ApplyResult, error)
}

// CoreReader читает колонки батча (keys это номера колонок каталога) и строку
// артикула. Реализация проверяет форму ответа ядра по протоколу.
type CoreReader interface {
	Lookup(ctx context.Context, articles []int64, keys []int) (LookupResult, error)
	State(ctx context.Context, article int64) (StateResult, error)
}

// Core собирает все вызовы proto/core/v1/core.proto в терминах шлюза.
type Core interface {
	CoreApplier
	CoreReader
	// Bootstrap передаёт ядру строки бутстрапа потоком: produce вызывает send
	// для каждой строки в порядке файла, ошибка produce прерывает поток.
	Bootstrap(ctx context.Context, produce func(send func(*catalog.Row) error) error) (BootstrapResult, error)
	// Stats отдаёт метрики датасета.
	Stats(ctx context.Context) (Stats, error)
	// Init передаёт ядру каталог шлюза.
	Init(ctx context.Context) (InitResult, error)
	// LoadSnapshot просит ядро загрузить последнюю пригодную версию снапшота.
	LoadSnapshot(ctx context.Context) (LoadSnapshotResult, error)
	// WriteSnapshot просит ядро записать версию снапшота.
	WriteSnapshot(ctx context.Context, now time.Time) (WriteSnapshotResult, error)
}
