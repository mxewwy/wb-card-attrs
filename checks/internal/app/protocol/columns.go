package protocol

import (
	"fmt"
	"slices"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Правила колонок: контракт, раздел 2, и core.proto, DictColumn, NumColumn и
// SparseColumn.
const (
	ruleDict   = "dict: idx по элементу на позицию, индекс словаря для PRESENT, -1 для ABSENT и ненайденного артикула, -2 для UNPARSED; словарь из значений PRESENT без повторов и без лишних значений"
	ruleNum    = "num: val и valid по элементу на позицию, valid истинно только для PRESENT; unparsed это возрастающий список позиций UNPARSED"
	ruleSparse = "sparse: present возрастающий список позиций PRESENT, value того же размера, unparsed возрастающий список позиций UNPARSED, списки не пересекаются"
)

func ascending(xs []uint32, n int) bool {
	for i, x := range xs {
		if int(x) >= n || (i > 0 && xs[i-1] >= x) {
			return false
		}
	}
	return true
}

// decodeColumn проверяет форму колонки ключа k на n позиций и раскодирует её в
// ячейки по позициям.
func decodeColumn(k dataset.Key, col *corev1.Column, n int) ([]dataset.Cell, error) {
	cells := make([]dataset.Cell, n)
	switch enc := col.GetEnc().(type) {
	case *corev1.Column_Dict:
		if k.Encoding != dataset.EncDict {
			return nil, fail("кодировка колонки совпадает с каталогом, ключ "+k.Name, k.Encoding, "dict")
		}
		d := enc.Dict
		if len(d.GetIdx()) != n {
			return nil, fail(ruleDict+"; ключ "+k.Name, fmt.Sprintf("len(idx) = %d", n), len(d.GetIdx()))
		}
		seen := map[string]bool{}
		for _, s := range d.GetDict() {
			if seen[s] {
				return nil, fail(ruleDict+"; ключ "+k.Name, "словарь без повторов", fmt.Sprintf("повтор %q, словарь из %d значений", s, len(d.GetDict())))
			}
			seen[s] = true
		}
		used := make([]bool, len(d.GetDict()))
		for p, i := range d.GetIdx() {
			switch {
			case i == -1:
			case i == -2:
				cells[p].Status = dataset.Unparsed
			case i >= 0 && int(i) < len(d.GetDict()):
				cells[p] = dataset.Cell{Status: dataset.Present, Str: d.GetDict()[i]}
				used[i] = true
			default:
				return nil, fail(ruleDict+"; ключ "+k.Name, fmt.Sprintf("idx от -2 до %d", len(d.GetDict())-1), fmt.Sprintf("idx[%d] = %d", p, i))
			}
		}
		if i := slices.Index(used, false); i >= 0 {
			return nil, fail(ruleDict+"; ключ "+k.Name, "каждое значение словаря упомянуто в idx", fmt.Sprintf("dict[%d] = %q без ссылки", i, d.GetDict()[i]))
		}
	case *corev1.Column_Num:
		if k.Encoding != dataset.EncNum {
			return nil, fail("кодировка колонки совпадает с каталогом, ключ "+k.Name, k.Encoding, "num")
		}
		c := enc.Num
		if len(c.GetVal()) != n || len(c.GetValid()) != n {
			return nil, fail(ruleNum+"; ключ "+k.Name, fmt.Sprintf("len(val) = len(valid) = %d", n), fmt.Sprintf("%d и %d", len(c.GetVal()), len(c.GetValid())))
		}
		if !ascending(c.GetUnparsed(), n) {
			return nil, fail(ruleNum+"; ключ "+k.Name, "возрастающие позиции меньше "+fmt.Sprint(n), c.GetUnparsed())
		}
		for _, p := range c.GetUnparsed() {
			if c.GetValid()[p] {
				return nil, fail(ruleNum+"; ключ "+k.Name, "valid ложно на позиции UNPARSED", fmt.Sprintf("valid[%d] истинно", p))
			}
			cells[p].Status = dataset.Unparsed
		}
		for p, ok := range c.GetValid() {
			if !ok {
				continue
			}
			cells[p].Status = dataset.Present
			if k.Type == dataset.TypeInt {
				cells[p].Int = int32(c.GetVal()[p])
				if float64(cells[p].Int) != c.GetVal()[p] {
					return nil, fail("целый ключ передаётся как double без дробной части; ключ "+k.Name, "целое число", c.GetVal()[p])
				}
			} else {
				cells[p].Float = c.GetVal()[p]
			}
		}
	case *corev1.Column_Sparse:
		if k.Encoding != dataset.EncSparse {
			return nil, fail("кодировка колонки совпадает с каталогом, ключ "+k.Name, k.Encoding, "sparse")
		}
		s := enc.Sparse
		if !ascending(s.GetPresent(), n) || !ascending(s.GetUnparsed(), n) || len(s.GetValue()) != len(s.GetPresent()) {
			return nil, fail(ruleSparse+"; ключ "+k.Name, "возрастающие present и unparsed, len(value) = len(present)",
				fmt.Sprintf("present %v, unparsed %v, len(value) %d", s.GetPresent(), s.GetUnparsed(), len(s.GetValue())))
		}
		for i, p := range s.GetPresent() {
			cells[p] = dataset.Cell{Status: dataset.Present, Str: s.GetValue()[i]}
		}
		for _, p := range s.GetUnparsed() {
			if cells[p].Status == dataset.Present {
				return nil, fail(ruleSparse+"; ключ "+k.Name, "позиция только в одном списке", fmt.Sprintf("позиция %d и в present, и в unparsed", p))
			}
			cells[p].Status = dataset.Unparsed
		}
	default:
		return nil, fail("колонка ответа заполнена: dict, num или sparse; ключ "+k.Name, k.Encoding, "пустая колонка")
	}
	return cells, nil
}

// sameCell сравнивает ячейку из ответа с ожидаемой: статус и значение при PRESENT.
func sameCell(k dataset.Key, want, got dataset.Cell) bool {
	if want.Status != got.Status {
		return false
	}
	if want.Status != dataset.Present {
		return true
	}
	switch k.Type {
	case dataset.TypeInt:
		return want.Int == got.Int
	case dataset.TypeFloat:
		return want.Float == got.Float
	default:
		return want.Str == got.Str
	}
}

func cellString(k dataset.Key, c dataset.Cell) string {
	if c.Status != dataset.Present {
		return c.Status.String()
	}
	switch k.Type {
	case dataset.TypeInt:
		return fmt.Sprintf("present %d", c.Int)
	case dataset.TypeFloat:
		return fmt.Sprintf("present %v", c.Float)
	default:
		return fmt.Sprintf("present %q", c.Str)
	}
}
