// Package catalog описывает курируемые ключи сервиса (контракт, раздел 2) и
// общие типы ячейки и строки. Набор ключей зашит в шлюз и передаётся ядру
// вызовом Init.
package catalog

import (
	"fmt"
	"hash/crc32"
	"strings"
)

// Type задаёт тип значения ключа.
type Type string

// Типы значений каталога.
const (
	TypeString Type = "string"
	TypeInt    Type = "int"
	TypeFloat  Type = "float"
)

// Encoding задаёт кодировку колонки ключа в ответе батча.
type Encoding string

// Кодировки колонок ответа.
const (
	EncDict   Encoding = "dict"
	EncNum    Encoding = "num"
	EncSparse Encoding = "sparse"
)

// Key описывает один курируемый ключ. Поля сериализуются в GET /v1/keys.
type Key struct {
	Name        string   `json:"key"`
	Type        Type     `json:"type"`
	Encoding    Encoding `json:"encoding"`
	Description string   `json:"description"`
	Source      string   `json:"source"`
}

// Строковое значение длиннее MaxStringBytes после обрезки пробелов получает
// UNPARSED.
const MaxStringBytes = 64

// MaxKeysPerRequest ограничивает число ключей в запросе батча.
const MaxKeysPerRequest = 20

var keys = []Key{
	{Name: "country", Type: TypeString, Encoding: EncDict, Description: "Страна-изготовитель товара", Source: "Страна-изготовитель"},
	{Name: "items_in_pack", Type: TypeInt, Encoding: EncNum, Description: "Число предметов в упаковке", Source: "Штук в упаковке"},
	{Name: "weight_kg", Type: TypeFloat, Encoding: EncNum, Description: "Масса с упаковкой в килограммах", Source: "Масса с упаковкой"},
	{Name: "certificate_code", Type: TypeString, Encoding: EncSparse, Description: "Номер сертификата, есть у части карточек", Source: "Номер сертификата"},
}

// Keys возвращает каталог в порядке Init: номер ключа это номер колонки в
// вызовах ядра. Срез нельзя менять.
func Keys() []Key { return keys }

// Len возвращает число ключей каталога.
func Len() int { return len(keys) }

// Index возвращает номер колонки ключа по имени.
func Index(name string) (int, bool) {
	for i, k := range keys {
		if k.Name == name {
			return i, true
		}
	}
	return 0, false
}

// SchemaHashRule задаёт версию правила schema_hash из core.proto, число в
// префиксе "format=1". Меняется только вместе с протоколом.
const SchemaHashRule = 1

// SchemaHash возвращает хэш каталога по правилу core.proto: CRC-32 IEEE от
// "format=1" и ";имя:тип:кодировка" в порядке каталога.
func SchemaHash() string { return hashOf(keys) }

func hashOf(ks []Key) string {
	var b strings.Builder
	fmt.Fprintf(&b, "format=%d", SchemaHashRule)
	for _, k := range ks {
		fmt.Fprintf(&b, ";%s:%s:%s", k.Name, k.Type, k.Encoding)
	}
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(b.String())))
}

// Status умещается в два бита. Нулевое значение ABSENT: характеристики
// у карточки нет.
type Status uint8

// Статусы ячейки.
const (
	Absent   Status = 0
	Present  Status = 1
	Unparsed Status = 2
)

// String возвращает статус в виде для API и метрик.
func (s Status) String() string {
	switch s {
	case Present:
		return "present"
	case Unparsed:
		return "unparsed"
	default:
		return "absent"
	}
}

// В Cell значение заполнено по типу ключа и только
// при PRESENT.
type Cell struct {
	Status Status
	Int    int32
	Float  float64
	Str    string
}

// Row уходит в Apply и Bootstrap после нормализации. UpdatedAt
// это occurred_at в наносекундах Unix. Строка с Deleted несёт только версию:
// она нужна ядру для отсева старых событий.
type Row struct {
	Article   int64
	Version   int64
	UpdatedAt int64
	Deleted   bool
	Cells     []Cell
}
