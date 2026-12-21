package coremodel

import (
	"slices"
	"testing"

	"example.com/card-attrs/internal/dataset"
)

func TestApply(t *testing.T) {
	m := New()
	m.Put(&dataset.Row{Article: 1, Version: 1}, &dataset.Row{Article: 2, Version: 1})
	rows := []*dataset.Row{
		{Article: 1, Version: 2}, {Article: 1, Version: 2}, {Article: 1, Version: 1},
		{Article: 9, Version: 5}, {Article: 2, Version: 2, Deleted: true}, {Article: 2, Version: 1},
	}
	before := m.Clone()
	res, known := m.Apply(rows)
	if !slices.Equal(res, []Decision{Applied, Duplicate, Stale, Applied, Applied, Stale}) || !slices.Equal(known, []int64{1, 2, 2, 0, 1, 2}) {
		t.Fatalf("results %v, known %v", res, known)
	}
	if m.Live() != 2 || !slices.Equal(m.Articles(), []int64{1, 2, 9}) || before.Live() != 2 || before.Rows[1].Version != 1 {
		t.Fatalf("модель %v, копия %v", m.Rows, before.Rows)
	}
	if _, ok := m.Visible(2); ok {
		t.Fatal("удалённый артикул виден")
	}
}
