package dataset

import (
	"fmt"
	"hash/crc32"
	"strings"
	"time"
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

// Имена курируемых ключей.
const (
	KeyCountry = "country"
	KeyItems   = "items_in_pack"
	KeyWeight  = "weight_kg"
	KeyCert    = "certificate_code"
)

// Key описывает курируемый ключ (контракт, раздел 2).
type Key struct {
	Name     string
	Type     Type
	Encoding Encoding
	Source   string
}

var keys = []Key{
	{KeyCountry, TypeString, EncDict, Country},
	{KeyItems, TypeInt, EncNum, Items},
	{KeyWeight, TypeFloat, EncNum, Weight},
	{KeyCert, TypeString, EncSparse, Cert},
}

var keyNames = []string{KeyCountry, KeyItems, KeyWeight, KeyCert}

// Keys возвращает каталог в порядке колонок. Срез нельзя менять.
func Keys() []Key { return keys }

// KeyNames возвращает имена ключей в порядке каталога. Срез нельзя менять.
func KeyNames() []string { return keyNames }

// Len возвращает число ключей каталога.
func Len() int { return len(keys) }

// SchemaHash возвращает хэш каталога по правилу из core.proto, сообщение Key.
// Шлюз считает тот же хэш сам: ожидание намеренно не берётся у проверяемого кода.
func SchemaHash() string {
	var b strings.Builder
	b.WriteString("format=1")
	for _, k := range keys {
		fmt.Fprintf(&b, ";%s:%s:%s", k.Name, k.Type, k.Encoding)
	}
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(b.String())))
}

// Значения Status совпадают с CellStatus в core.proto.
type Status uint8

// Статусы ячейки.
const (
	Absent   Status = 0
	Present  Status = 1
	Unparsed Status = 2
)

// String возвращает статус в том виде, в каком он отдаётся в API и метриках.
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

// В Cell заполнено одно из полей значения по типу ключа, и только при
// статусе PRESENT.
type Cell struct {
	Status Status
	Int    int32
	Float  float64
	Str    string
}

func Str(s string) Cell { return Cell{Status: Present, Str: s} }

func Int(i int32) Cell { return Cell{Status: Present, Int: i} }

func Float(f float64) Cell { return Cell{Status: Present, Float: f} }

// Ячейки без значения.
var (
	absent   = Cell{Status: Absent}
	unparsed = Cell{Status: Unparsed}
)

func cells(c ...Cell) []Cell { return c }

// Row повторяет строку, которую шлюз передаёт ядру. UpdatedAt в
// наносекундах Unix; у удалённой строки значима только версия.
type Row struct {
	Article   int64
	Version   int64
	UpdatedAt int64
	Deleted   bool
	Cells     []Cell
}

// Номера ключей в каталоге.
const (
	iCountry = iota
	iItems
	iWeight
	iCert
)

// RegularCells возвращает ячейки обычной карточки артикула.
func RegularCells(article int64) []Cell {
	c := cells(Str(CountryOf(article)), Int(ItemsOf(article)), Float(WeightOf(article)), absent)
	if cert, ok := CertOf(article); ok {
		c[iCert] = Str(cert)
	}
	return c
}

// WeightCells возвращает ячейки обычной карточки артикула с изменённым весом.
func WeightCells(article int64, weight float64) []Cell {
	c := RegularCells(article)
	c[iWeight] = Float(weight)
	return c
}

// LinkedCells возвращает ячейки карточки, связанной с версией v.
func LinkedCells(v int64) []Cell {
	return cells(Str(Countries[v%5]), Int(int32(v)), Float(float64(v)+0.5), Str(fmt.Sprintf("V-%d", v)))
}

// BootstrapCells возвращает ячейки артикула из файла бутстрапа или nil.
// override называет ключ с переопределённым правилом конфликта: KeyWeight или KeyItems.
func BootstrapCells(article int64, override string) []Cell {
	if !InBootstrap(article) {
		return nil
	}
	s, ok := specials[article]
	if !ok {
		return RegularCells(article)
	}
	out := append([]Cell(nil), s.want...)
	if override == KeyItems {
		for i, c := range s.alt {
			out[i] = c
		}
	}
	return out
}

var bootstrapNanos = func() int64 {
	t, err := time.Parse(time.RFC3339, BootstrapTime)
	if err != nil {
		panic(err)
	}
	return t.UnixNano()
}()

// BootstrapRows возвращает строки файла бутстрапа так, как шлюз передаёт их
// ядру после нормализации с правилом конфликта override.
func BootstrapRows(override string) []*Row {
	out := make([]*Row, 0, Rows)
	for a := int64(FirstArticle); a < FirstArticle+Rows; a++ {
		out = append(out, &Row{Article: a, Version: 1, UpdatedAt: bootstrapNanos, Cells: BootstrapCells(a, override)})
	}
	return out
}

// LinkedRow возвращает строку события Linked после нормализации шлюза.
func LinkedRow(article, v int64, occurredAt string) *Row {
	t, err := time.Parse(time.RFC3339Nano, occurredAt)
	if err != nil {
		panic(fmt.Sprintf("dataset: occurred_at %q: %v", occurredAt, err))
	}
	return &Row{Article: article, Version: v, UpdatedAt: t.UnixNano(), Cells: LinkedCells(v)}
}

var specials = map[int64]special{
	30000001: { // законный ноль
		s:    map[string]string{Items: "0 шт"},
		g:    map[string]string{Country: "Китай", Weight: "0 кг"},
		want: cells(Str("Китай"), Int(0), Float(0), absent),
	},
	30000002: { // пустая строка
		s:    map[string]string{Items: "1 шт", Cert: "   "},
		g:    map[string]string{Country: "", Weight: "0.5 кг"},
		want: cells(Str(""), Int(1), Float(0.5), Str("")),
	},
	30000003: { // характеристик нет
		want: cells(absent, absent, absent, absent),
	},
	30000004: { // значение не приводится к типу
		s:    map[string]string{Items: "много", Cert: nines100},
		g:    map[string]string{Country: x100, Weight: "около 2 кг"},
		want: cells(unparsed, unparsed, unparsed, unparsed),
	},
	30000005: { // единицы
		s:    map[string]string{Items: "6 шт"},
		g:    map[string]string{Country: "Россия", Weight: "18.4 кг"},
		want: cells(Str("Россия"), Int(6), Float(18.4), absent),
	},
	30000006: { // запятая и слитная единица
		s:    map[string]string{Items: "12шт"},
		g:    map[string]string{Country: "Россия", Weight: "18,4 кг"},
		want: cells(Str("Россия"), Int(12), Float(18.4), absent),
	},
	30000007: { // число без единицы, пробелы
		s:    map[string]string{Items: "3"},
		g:    map[string]string{Country: "Россия", Weight: " 2.50 "},
		want: cells(Str("Россия"), Int(3), Float(2.5), absent),
	},
	30000008: { // дробь в целом ключе, пустая строка в числовом
		s:    map[string]string{Items: "6.5 шт"},
		g:    map[string]string{Country: "Россия", Weight: ""},
		want: cells(Str("Россия"), unparsed, unparsed, absent),
	},
	30000009: { // конфликт источников
		s:    map[string]string{Country: "Россия", Items: "2 шт", Weight: "1.5 кг", Cert: "A-1"},
		g:    map[string]string{Country: "Китай", Items: "4 шт", Weight: "2.5 кг", Cert: "B-2"},
		want: cells(Str("Китай"), Int(4), Float(1.5), Str("B-2")),
		alt:  map[int]Cell{iItems: Int(2), iWeight: Float(2.5)},
	},
	30000010: { // характеристика только в неприоритетном источнике
		s:    map[string]string{Country: "Турция", Items: "5 шт", Cert: "C-3"},
		g:    map[string]string{Weight: "3 кг"},
		want: cells(Str("Турция"), Int(5), Float(3), Str("C-3")),
	},
	30000011: { // приоритетный источник не приводится к типу
		s:    map[string]string{Items: "3 шт", Weight: "тяжёлый"},
		g:    map[string]string{Country: "Китай", Items: "много", Weight: "2 кг"},
		want: cells(Str("Китай"), unparsed, unparsed, absent),
		alt:  map[int]Cell{iItems: Int(3), iWeight: Float(2)},
	},
	30000012: { // одинаковое значение в обоих источниках
		s:    map[string]string{Country: "Беларусь", Items: "2 шт", Weight: "1 кг"},
		g:    map[string]string{Country: "Беларусь", Items: "2 шт", Weight: "1.0 кг"},
		want: cells(Str("Беларусь"), Int(2), Float(1), absent),
	},
}
