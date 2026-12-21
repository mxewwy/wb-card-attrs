package catalog

import (
	"testing"

	"example.com/card-attrs/internal/dataset"
)

func TestCatalogMatchesContract(t *testing.T) {
	want := []struct {
		name   string
		typ    Type
		enc    Encoding
		source string
	}{
		{"country", TypeString, EncDict, "Страна-изготовитель"},
		{"items_in_pack", TypeInt, EncNum, "Штук в упаковке"},
		{"weight_kg", TypeFloat, EncNum, "Масса с упаковкой"},
		{"certificate_code", TypeString, EncSparse, "Номер сертификата"},
	}
	if Len() != len(want) {
		t.Fatalf("ключей %d, ожидалось %d", Len(), len(want))
	}
	for i, w := range want {
		k := Keys()[i]
		if k.Name != w.name || k.Type != w.typ || k.Encoding != w.enc || k.Source != w.source || k.Description == "" {
			t.Errorf("ключ %d: %+v, ожидалось %+v", i, k, w)
		}
		if idx, ok := Index(w.name); !ok || idx != i {
			t.Errorf("Index(%q) = %d, %v", w.name, idx, ok)
		}
	}
	if _, ok := Index("color"); ok {
		t.Error("неизвестный ключ найден в каталоге")
	}
}

func TestSchemaHashStableAndSensitive(t *testing.T) {
	h := SchemaHash()
	if len(h) != 8 || h != SchemaHash() {
		t.Fatalf("хэш схемы %q нестабилен или не 8 знаков", h)
	}
	changed := append([]Key(nil), keys...)
	changed[1].Type = TypeFloat
	if hashOf(changed) == h {
		t.Error("смена типа ключа не изменила хэш схемы")
	}
	if hashOf(changed[:3]) == h {
		t.Error("смена набора ключей не изменила хэш схемы")
	}
}

func TestStatusString(t *testing.T) {
	for s, want := range map[Status]string{Absent: "absent", Present: "present", Unparsed: "unparsed"} {
		if s.String() != want {
			t.Errorf("%d: %q", s, s.String())
		}
	}
}

// Каталог и schema_hash шлюза совпадают с тем, что ждут проверки.
func TestCatalogMatchesDataset(t *testing.T) {
	if SchemaHash() != dataset.SchemaHash() {
		t.Errorf("schema_hash шлюза %s, датасета проверки %s", SchemaHash(), dataset.SchemaHash())
	}
	if Len() != dataset.Len() {
		t.Fatalf("ключей у шлюза %d, в датасете %d", Len(), dataset.Len())
	}
	for i, k := range dataset.Keys() {
		g := Keys()[i]
		if g.Name != k.Name || string(g.Type) != string(k.Type) || string(g.Encoding) != string(k.Encoding) || g.Source != k.Source {
			t.Errorf("ключ %d: шлюз %+v, датасет %+v", i, g, k)
		}
	}
	for s, d := range map[Status]dataset.Status{Absent: dataset.Absent, Present: dataset.Present, Unparsed: dataset.Unparsed} {
		if uint8(s) != uint8(d) || s.String() != d.String() {
			t.Errorf("статус %v: в датасете %v", s, d)
		}
	}
}
