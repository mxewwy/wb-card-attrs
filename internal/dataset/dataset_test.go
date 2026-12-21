package dataset

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
)

// Файл бутстрапа побайтно тот же, что пишет checks/cmd/check -bootstrap, и
// каждая его строка это событие версии 1 по схеме CardUpdated.
func TestBootstrapGolden(t *testing.T) {
	b := Bootstrap()
	const want = "c20566fcb5c84a6b14fa720a2bd82db534182528cccbe5ebfe0d8793bcad8389"
	if got := fmt.Sprintf("%x", sha256.Sum256(b)); got != want || len(b) != 567992 {
		t.Fatalf("sha256 %s, длина %d; ожидалось %s и 567992", got, len(b), want)
	}
	lines := bytes.Split(bytes.TrimSuffix(b, []byte("\n")), []byte("\n"))
	if len(lines) != Rows {
		t.Fatalf("строк %d, ожидалось %d", len(lines), Rows)
	}
	for i, l := range lines {
		var ev struct {
			EventID       string `json:"event_id"`
			SchemaVersion int    `json:"schema_version"`
			Article       int64  `json:"article"`
			Version       int    `json:"version"`
			OccurredAt    string `json:"occurred_at"`
		}
		if err := json.Unmarshal(l, &ev); err != nil {
			t.Fatalf("строка %d: %v", i+1, err)
		}
		if ev.Article != FirstArticle+int64(i) || ev.Version != 1 || ev.SchemaVersion != 1 || ev.OccurredAt != BootstrapTime || len(ev.EventID) != 36 {
			t.Fatalf("строка %d: %+v", i+1, ev)
		}
	}
}

// Ожидания сверяются с числами, которые контракт приводит дословно (сценарии
// 4 и 6-8): расхождение значит ошибку в датасете или в контракте.
func TestCellsMatchContract(t *testing.T) {
	scenario4 := []int64{30000105, 30000101, 30000110, 30000103, 30000102, 30000109, 30000104, 30000108, 30000107, 30000106}
	wantCountry := []string{"Китай", "Россия", "Китай", "Узбекистан", "Беларусь", "Турция", "Турция", "Узбекистан", "Беларусь", "Россия"}
	wantItems := []int32{4, 6, 3, 2, 1, 2, 3, 1, 6, 5}
	wantWeight := []float64{6.5, 5.5, 7.75, 6, 5.75, 7.5, 6.25, 7.25, 7, 6.75}
	nPresent, nAbsent := 0, 0
	for i, a := range scenario4 {
		c := BootstrapCells(a, KeyWeight)
		if c[0] != Str(wantCountry[i]) || c[1] != Int(wantItems[i]) || c[2] != Float(wantWeight[i]) {
			t.Errorf("артикул %d: %v", a, c)
		}
		for _, x := range c {
			switch x.Status {
			case Present:
				nPresent++
			case Absent:
				nAbsent++
			}
		}
	}
	if nPresent != 32 || nAbsent != 8 {
		t.Errorf("сценарий 4: present %d, absent %d, в контракте 32 и 8", nPresent, nAbsent)
	}
	if c := BootstrapCells(30000105, KeyWeight)[3]; c != Str("RU-D-CN-30000105") {
		t.Errorf("сертификат 30000105: %v", c)
	}
	if c := BootstrapCells(30000101, KeyWeight); c[0] != Str("Россия") || c[1] != Int(6) || c[2] != Float(5.5) || c[3].Status != Absent {
		t.Errorf("артикул 30000101: %v", c)
	}

	// Сценарий 6: country "Китай", PRESENT "", ABSENT, UNPARSED
	wantCountry6 := []Cell{Str("Китай"), Str(""), {}, {Status: Unparsed}}
	for i, a := range []int64{30000001, 30000002, 30000003, 30000004} {
		if c := BootstrapCells(a, KeyWeight)[0]; c != wantCountry6[i] {
			t.Errorf("сценарий 6, артикул %d: country %v", a, c)
		}
	}

	// Сценарий 8 для обоих правил конфликта
	type row struct{ items, weight Cell }
	u := Cell{Status: Unparsed}
	for override, want := range map[string][]row{
		KeyWeight: {{Int(4), Float(1.5)}, {Int(5), Float(3)}, {u, u}, {Int(2), Float(1)}},
		KeyItems:  {{Int(2), Float(2.5)}, {Int(5), Float(3)}, {Int(3), Float(2)}, {Int(2), Float(1)}},
	} {
		for i := range 4 {
			a := int64(30000009 + i)
			c := BootstrapCells(a, override)
			if c[1] != want[i].items || c[2] != want[i].weight {
				t.Errorf("override %s, артикул %d: %v", override, a, c)
			}
		}
	}
	if BootstrapCells(39000001, KeyWeight) != nil || BootstrapCells(31000001, KeyWeight) != nil {
		t.Error("артикулы вне файла бутстрапа должны давать nil")
	}
}

// Событие: event_id и места характеристик обычной и связанной карточки.
func TestEvents(t *testing.T) {
	e := Regular(30000105, 2, BootstrapTime, "9.5 кг")
	if e.EventID != "00000000-0000-4000-8000-003000010502" {
		t.Errorf("event_id %s", e.EventID)
	}
	want := `{"event_id":"00000000-0000-4000-8000-003000010502","schema_version":1,"article":30000105,"version":2,"occurred_at":"2026-01-01T00:00:00Z","specs":[{"name":"Цвет","value":"чёрный"},{"name":"Штук в упаковке","value":"4 шт"},{"name":"Номер сертификата","value":"RU-D-CN-30000105"}],"spec_groups":[{"title":"Основное","specs":[{"name":"Страна-изготовитель","value":"Китай"},{"name":"Комплектация","value":"коробка"}]},{"title":"Размеры и масса","specs":[{"name":"Масса с упаковкой","value":"9.5 кг"}]}]}`
	if got := string(e.JSON()); got != want {
		t.Errorf("тело события:\n%s\nожидалось\n%s", got, want)
	}
	if got := string(e.JSONArticle("abc")); !bytes.Contains([]byte(got), []byte(`"article":"abc"`)) {
		t.Errorf("article строкой: %s", got)
	}
	l := Linked(30000401, 7, BootstrapTime)
	if r := LinkedRow(30000401, 7, BootstrapTime); r.Version != 7 || r.UpdatedAt != bootstrapNanos || r.Cells[1] != Int(7) || r.Cells[2] != Float(7.5) || r.Cells[0] != Str(Countries[2]) || r.Cells[3] != Str("V-7") {
		t.Errorf("связанная строка %+v", r)
	}
	if l.Specs[1] != (Spec{Items, "7 шт"}) || l.SpecGroups[1].Specs[0] != (Spec{Weight, "7.5 кг"}) {
		t.Errorf("связанная карточка %+v", l)
	}
	rows := BootstrapRows(KeyWeight)
	if len(rows) != Rows || rows[0].Article != FirstArticle || rows[999].Article != 30001000 || rows[0].UpdatedAt != bootstrapNanos {
		t.Errorf("строки бутстрапа: %d", len(rows))
	}
}
