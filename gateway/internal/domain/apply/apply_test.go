package apply

import (
	"testing"
	"time"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/domain/normalize"
)

func TestRow(t *testing.T) {
	n := normalize.New([]string{"weight_kg"})
	at := time.Date(2026, 1, 15, 10, 41, 8, 0, time.UTC)
	ev := &event.CardUpdated{Article: 30000301, Version: 2, OccurredAt: at, Card: normalize.Card{
		Specs: []normalize.Spec{{Name: "Штук в упаковке", Value: "9 шт"}},
	}}
	r := Row(ev, n)
	if r.Article != 30000301 || r.Version != 2 || r.UpdatedAt != at.UnixNano() || r.Deleted {
		t.Errorf("строка: %+v", r)
	}
	if len(r.Cells) != catalog.Len() || r.Cells[1] != (catalog.Cell{Status: catalog.Present, Int: 9}) || r.Cells[0].Status != catalog.Absent {
		t.Errorf("ячейки: %+v", r.Cells)
	}

	ev.Deleted = true
	r = Row(ev, n)
	if !r.Deleted || len(r.Cells) != catalog.Len() || r.Cells[1].Status != catalog.Absent {
		t.Errorf("надгробие: %+v", r)
	}
}
