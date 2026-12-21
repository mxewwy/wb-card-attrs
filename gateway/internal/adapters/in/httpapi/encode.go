package httpapi

import (
	"encoding/json"
	"math"
	"strconv"

	"example.com/card-attrs/gateway/internal/ports"
)

// Колоночный ответ батча (контракт, раздел 2). Колонки приходят из ядра уже
// закодированными; шлюз пишет их в JSON и считает ячейки для batch_cells_total.

// countCells добавляет к c ячейки одной колонки из n позиций, notFound из
// них ненайденные. ABSENT не уходит ниже нуля: форму колонки проверил адаптер
// ядра.
func countCells(c *ports.BatchCells, col ports.Column, n, notFound int) {
	present, unparsed := 0, 0
	switch {
	case col.Dict != nil:
		for _, i := range col.Dict.Idx {
			switch {
			case i >= 0:
				present++
			case i == idxUnparsed:
				unparsed++
			}
		}
	case col.Sparse != nil:
		present, unparsed = len(col.Sparse.Present), len(col.Sparse.Unparsed)
	case col.Num != nil:
		for _, ok := range col.Num.Valid {
			if ok {
				present++
			}
		}
		unparsed = len(col.Num.Unparsed)
	}
	c.Present += present
	c.Unparsed += unparsed
	c.NotFound += notFound
	c.Absent += n - present - unparsed - notFound
}

// По core.proto в idx колонки dict -1 означает ABSENT или ненайденный артикул, -2 UNPARSED.
const idxUnparsed = -2

// appendColumn пишет колонку в JSON вручную: в ответе тысячи чисел, и reflect
// в encoding/json заметен в профиле. Строки экранирует encoding/json.
func appendColumn(b []byte, col ports.Column) []byte {
	switch {
	case col.Dict != nil:
		return appendDict(b, col.Dict)
	case col.Sparse != nil:
		return appendSparse(b, col.Sparse)
	default:
		return appendNum(b, col.Num)
	}
}

func appendDict(b []byte, c *ports.DictColumn) []byte {
	b = append(b, `{"enc":"dict","dict":[`...)
	for i, s := range c.Dict {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendString(b, s)
	}
	b = append(b, `],"idx":[`...)
	for i, v := range c.Idx {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, int64(v), 10)
	}
	return append(b, "]}"...)
}

func appendNum(b []byte, c *ports.NumColumn) []byte {
	b = append(b, `{"enc":"num","val":[`...)
	for i, v := range c.Val {
		if i > 0 {
			b = append(b, ',')
		}
		if c.Valid[i] { // длину Valid проверил адаптер ядра
			b = appendFloat(b, v)
		} else {
			b = append(b, "null"...)
		}
	}
	b = append(b, `],"unparsed":`...)
	b = appendPositions(b, c.Unparsed)
	return append(b, '}')
}

func appendSparse(b []byte, c *ports.SparseColumn) []byte {
	b = append(b, `{"enc":"sparse","present":`...)
	b = appendPositions(b, c.Present)
	b = append(b, `,"value":[`...)
	for i, s := range c.Value {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendString(b, s)
	}
	b = append(b, `],"unparsed":`...)
	b = appendPositions(b, c.Unparsed)
	return append(b, '}')
}

func appendPositions(b []byte, vals []uint32) []byte {
	b = append(b, '[')
	for i, v := range vals {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendUint(b, uint64(v), 10)
	}
	return append(b, ']')
}

// appendFloat пишет число кратчайшей точной записью, без экспоненты от 1e-6
// до 1e21, как encoding/json. Вне диапазона запись может отличаться (1e-07
// против 1e-7), значение то же.
func appendFloat(b []byte, f float64) []byte {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return append(b, "null"...)
	}
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	return strconv.AppendFloat(b, f, format, -1, 64)
}

func appendString(b []byte, s string) []byte {
	quoted, _ := json.Marshal(s) // строка кодируется всегда
	return append(b, quoted...)
}
