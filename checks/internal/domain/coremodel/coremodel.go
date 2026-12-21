// Package coremodel ведёт ожидаемое состояние датасета ядра в проверке по
// протоколу: последняя строка каждого артикула, включая удалённые, и offset.
package coremodel

import (
	"maps"
	"slices"

	"example.com/card-attrs/internal/dataset"
)

// Decision ожидается от ядра по каждой строке; значения совпадают с Decision
// в core.proto.
type Decision int32

// Решения по версии.
const (
	Applied Decision = iota + 1
	Duplicate
	Stale
)

// Model ведёт ожидаемое состояние датасета.
type Model struct {
	Rows    map[int64]*dataset.Row
	Offsets map[int32]int64
}

// New возвращает пустую модель.
func New() *Model { return &Model{Rows: map[int64]*dataset.Row{}, Offsets: map[int32]int64{}} }

// Clone возвращает копию модели; строки общие, их не меняют.
func (m *Model) Clone() *Model {
	return &Model{Rows: maps.Clone(m.Rows), Offsets: maps.Clone(m.Offsets)}
}

// Put записывает строки как последние применённые.
func (m *Model) Put(rows ...*dataset.Row) {
	for _, r := range rows {
		m.Rows[r.Article] = r
	}
}

// Visible возвращает строку артикула, если он известен и не удалён.
func (m *Model) Visible(article int64) (*dataset.Row, bool) {
	r, ok := m.Rows[article]
	return r, ok && !r.Deleted
}

// Live возвращает число видимых артикулов.
func (m *Model) Live() int {
	n := 0
	for _, r := range m.Rows {
		if !r.Deleted {
			n++
		}
	}
	return n
}

// Articles возвращает все известные артикулы по возрастанию, удалённые тоже.
func (m *Model) Articles() []int64 {
	out := slices.Collect(maps.Keys(m.Rows))
	slices.Sort(out)
	return out
}

// Apply считает ожидаемые решения по версии (контракт, раздел 3) с учётом
// предыдущих строк того же вызова и применяет их к модели. known это версия
// до строки, 0 для нового артикула.
func (m *Model) Apply(rows []*dataset.Row) (results []Decision, known []int64) {
	for _, row := range rows {
		k := int64(0)
		prev, exists := m.Rows[row.Article]
		if exists {
			k = prev.Version
		}
		d := Applied
		switch {
		case !exists || row.Version > k:
			m.Put(row)
		case row.Version == k:
			d = Duplicate
		default:
			d = Stale
		}
		results, known = append(results, d), append(known, k)
	}
	return results, known
}
