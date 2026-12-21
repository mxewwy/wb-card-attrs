package apply

import (
	"bytes"
	"testing"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/internal/dataset"
)

// Шлюз на событиях датасета проверки даёт те же строки, что ждут проверки из
// internal/dataset, иначе проверки и шлюз разошлись бы молча.

func cellsOf(c []catalog.Cell) []dataset.Cell {
	out := make([]dataset.Cell, len(c))
	for i, x := range c {
		out[i] = dataset.Cell{Status: dataset.Status(x.Status), Int: x.Int, Float: x.Float, Str: x.Str}
	}
	return out
}

func rowOf(t *testing.T, body []byte, n *normalize.Normalizer) *catalog.Row {
	t.Helper()
	ev, err := event.Parse(body)
	if err != nil {
		t.Fatalf("событие датасета не разбирается: %v: %s", err, body)
	}
	return Row(ev, n)
}

func sameRow(got *catalog.Row, want *dataset.Row) bool {
	if got.Article != want.Article || got.Version != want.Version || got.UpdatedAt != want.UpdatedAt || got.Deleted != want.Deleted || len(got.Cells) != len(want.Cells) {
		return false
	}
	for i, c := range cellsOf(got.Cells) {
		if c != want.Cells[i] {
			return false
		}
	}
	return true
}

// Нормализация шлюза на файле бутстрапа даёт dataset.BootstrapRows для обоих
// правил конфликта вариантов кейса.
func TestNormalizeMatchesDataset(t *testing.T) {
	lines := bytes.Split(bytes.TrimSpace(dataset.Bootstrap()), []byte("\n"))
	for _, override := range []string{dataset.KeyWeight, dataset.KeyItems} {
		n := normalize.New([]string{override})
		want := dataset.BootstrapRows(override)
		if len(lines) != len(want) {
			t.Fatalf("строк в файле %d, в датасете %d", len(lines), len(want))
		}
		for i, l := range lines {
			if got := rowOf(t, l, n); !sameRow(got, want[i]) {
				t.Errorf("override %s, строка %d: шлюз %+v, датасет %+v", override, i+1, *got, *want[i])
			}
		}
	}
}

// События сценариев нормализуются в ячейки, которые ждут проверки.
func TestEventsMatchDataset(t *testing.T) {
	n := normalize.New([]string{dataset.KeyWeight})
	const at = "2026-02-01T00:00:07Z"
	for _, a := range []int64{30000311, 30000315, 31000001} {
		got := rowOf(t, dataset.Regular(a, 2, at, "9.5 кг").JSON(), n)
		if c := cellsOf(got.Cells); !equalCells(c, dataset.WeightCells(a, 9.5)) {
			t.Errorf("обычная карточка %d с весом 9.5: %v", a, c)
		}
		got = rowOf(t, dataset.WeightCard(a, 4).Event(a, 2, at).JSON(), n)
		if c := cellsOf(got.Cells); !equalCells(c, dataset.WeightCells(a, 4)) {
			t.Errorf("обычная карточка %d с весом 4: %v", a, c)
		}
	}
	for _, v := range []int64{2, 16, 52} {
		got := rowOf(t, dataset.Linked(30000401, v, at).JSON(), n)
		if want := dataset.LinkedRow(30000401, v, at); !sameRow(got, want) {
			t.Errorf("связанная карточка версии %d: шлюз %+v, датасет %+v", v, *got, *want)
		}
	}
	got := rowOf(t, dataset.ForeignCard().Event(30000302, 2, at).JSON(), n)
	if c := cellsOf(got.Cells); !equalCells(c, make([]dataset.Cell, dataset.Len())) {
		t.Errorf("карточка без курируемых характеристик: %v", c)
	}
}

func equalCells(a, b []dataset.Cell) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
