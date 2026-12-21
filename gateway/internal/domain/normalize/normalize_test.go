package normalize

import (
	"strings"
	"testing"

	"example.com/card-attrs/gateway/internal/domain/catalog"
)

const (
	nCountry = "Страна-изготовитель"
	nItems   = "Штук в упаковке"
	nWeight  = "Масса с упаковкой"
	nCert    = "Номер сертификата"
)

func TestParseNumber(t *testing.T) {
	cases := []struct {
		in       string
		literal  string
		fraction bool
		ok       bool
	}{
		{"0", "0", false, true},
		{"6 шт", "6", false, true},
		{"12шт", "12", false, true},
		{"18.4 кг", "18.4", true, true},
		{"18,4 кг", "18.4", true, true},
		{"2.50", "2.50", true, true},
		{"1.0 кг", "1.0", true, true},
		{"-3", "-3", false, true},
		{"+7,5 kg", "+7.5", true, true},
		{"5 шт.", "5", false, true},
		{"3   кг", "3", false, true},
		{"0 кг", "0", false, true},
		{"", "", false, false},
		{"много", "", false, false},
		{"около 2 кг", "", false, false},
		{"2 кг нетто", "", false, false},
		{"2 кг2", "", false, false},
		{"1 000", "", false, false},
		{"1.", "", false, false},
		{".5", "", false, false},
		{"1.2.3", "", false, false},
		{"-", "", false, false},
		{"5 .", "", false, false},
	}
	for _, c := range cases {
		t.Run(c.in, func(t *testing.T) {
			lit, frac, ok := parseNumber(c.in)
			if ok != c.ok || lit != c.literal || frac != c.fraction {
				t.Errorf("parseNumber(%q) = %q, %v, %v; ожидалось %q, %v, %v", c.in, lit, frac, ok, c.literal, c.fraction, c.ok)
			}
		})
	}
}

func TestTyped(t *testing.T) {
	present := catalog.Present
	unparsed := catalog.Unparsed
	cases := []struct {
		name string
		typ  catalog.Type
		raw  string
		want catalog.Cell
	}{
		{"целое с единицей", catalog.TypeInt, "6 шт", catalog.Cell{Status: present, Int: 6}},
		{"законный ноль", catalog.TypeInt, "0 шт", catalog.Cell{Status: present, Int: 0}},
		{"дробь в целом ключе", catalog.TypeInt, "6.5 шт", catalog.Cell{Status: unparsed}},
		{"целое вне int32", catalog.TypeInt, "2147483648", catalog.Cell{Status: unparsed}},
		{"граница int32", catalog.TypeInt, "2147483647", catalog.Cell{Status: present, Int: 2147483647}},
		{"пустая строка в числовом", catalog.TypeFloat, "", catalog.Cell{Status: unparsed}},
		{"пробелы по краям", catalog.TypeFloat, " 2.50 ", catalog.Cell{Status: present, Float: 2.5}},
		{"запятая", catalog.TypeFloat, "18,4 кг", catalog.Cell{Status: present, Float: 18.4}},
		{"целое как float", catalog.TypeFloat, "3 кг", catalog.Cell{Status: present, Float: 3}},
		{"текст перед числом", catalog.TypeFloat, "около 2 кг", catalog.Cell{Status: unparsed}},
		{"float вне диапазона", catalog.TypeFloat, "1" + strings.Repeat("0", 400), catalog.Cell{Status: unparsed}},
		{"пустая строка законна", catalog.TypeString, "", catalog.Cell{Status: present, Str: ""}},
		{"три пробела", catalog.TypeString, "   ", catalog.Cell{Status: present, Str: ""}},
		{"64 байта", catalog.TypeString, strings.Repeat("X", 64), catalog.Cell{Status: present, Str: strings.Repeat("X", 64)}},
		{"65 байт", catalog.TypeString, strings.Repeat("X", 65), catalog.Cell{Status: unparsed}},
		{"33 буквы кириллицы это 66 байт", catalog.TypeString, strings.Repeat("я", 33), catalog.Cell{Status: unparsed}},
		{"неизвестный тип", catalog.Type("bool"), "1", catalog.Cell{Status: unparsed}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := typed(c.typ, c.raw); got != c.want {
				t.Errorf("typed(%s, %q) = %+v, ожидалось %+v", c.typ, c.raw, got, c.want)
			}
		})
	}
}

func TestResolve(t *testing.T) {
	cases := []struct {
		name             string
		inSpecs, inGroup bool
		specsFirst       bool
		want             string
		found            bool
	}{
		{"оба источника, правило по умолчанию", true, true, false, "g", true},
		{"оба источника, переопределение", true, true, true, "s", true},
		{"только specs", true, false, false, "s", true},
		{"только spec_groups при переопределении", false, true, true, "g", true},
		{"нет ни в одном", false, false, true, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, found := resolve("s", c.inSpecs, "g", c.inGroup, c.specsFirst)
			if got != c.want || found != c.found {
				t.Errorf("resolve = %q, %v; ожидалось %q, %v", got, found, c.want, c.found)
			}
		})
	}
}

// card собирает карточку из пар "имя, значение": s для specs, g для
// spec_groups одной группой.
func card(s, g []string) Card {
	var c Card
	for i := 0; i+1 < len(s); i += 2 {
		c.Specs = append(c.Specs, Spec{Name: s[i], Value: s[i+1]})
	}
	grp := SpecGroup{Title: "Основное"}
	for i := 0; i+1 < len(g); i += 2 {
		grp.Specs = append(grp.Specs, Spec{Name: g[i], Value: g[i+1]})
	}
	if len(grp.Specs) > 0 {
		c.SpecGroups = append(c.SpecGroups, grp)
	}
	return c
}

func str(s string) catalog.Cell            { return catalog.Cell{Status: catalog.Present, Str: s} }
func num(v int32) catalog.Cell             { return catalog.Cell{Status: catalog.Present, Int: v} }
func flt(v float64) catalog.Cell           { return catalog.Cell{Status: catalog.Present, Float: v} }
func absent() catalog.Cell                 { return catalog.Cell{} }
func unparsed() catalog.Cell               { return catalog.Cell{Status: catalog.Unparsed} }
func row(c ...catalog.Cell) []catalog.Cell { return c }

// TestNormalizeSpecialArticles проверяет особые артикулы контракта, раздел 1.1,
// для обоих переопределений правила конфликта.
func TestNormalizeSpecialArticles(t *testing.T) {
	x100 := strings.Repeat("X", 100)
	nines := strings.Repeat("9", 100)
	cases := []struct {
		article     int
		what        string
		card        Card
		weightFirst []catalog.Cell // переопределение у weight_kg
		itemsFirst  []catalog.Cell // переопределение у items_in_pack; nil означает то же самое
	}{
		{30000001, "законный ноль", card([]string{nItems, "0 шт"}, []string{nCountry, "Китай", nWeight, "0 кг"}),
			row(str("Китай"), num(0), flt(0), absent()), nil},
		{30000002, "пустая строка", card([]string{nItems, "1 шт", nCert, "   "}, []string{nCountry, "", nWeight, "0.5 кг"}),
			row(str(""), num(1), flt(0.5), str("")), nil},
		{30000003, "характеристик нет", card([]string{"Цвет", "чёрный"}, []string{"Комплектация", "коробка"}),
			row(absent(), absent(), absent(), absent()), nil},
		{30000004, "значение не приводится к типу", card([]string{nItems, "много", nCert, nines}, []string{nCountry, x100, nWeight, "около 2 кг"}),
			row(unparsed(), unparsed(), unparsed(), unparsed()), nil},
		{30000005, "единицы", card([]string{nItems, "6 шт"}, []string{nCountry, "Россия", nWeight, "18.4 кг"}),
			row(str("Россия"), num(6), flt(18.4), absent()), nil},
		{30000006, "запятая и слитная единица", card([]string{nItems, "12шт"}, []string{nCountry, "Россия", nWeight, "18,4 кг"}),
			row(str("Россия"), num(12), flt(18.4), absent()), nil},
		{30000007, "число без единицы, пробелы", card([]string{nItems, "3"}, []string{nCountry, "Россия", nWeight, " 2.50 "}),
			row(str("Россия"), num(3), flt(2.5), absent()), nil},
		{30000008, "дробь в целом ключе, пустая строка в числовом", card([]string{nItems, "6.5 шт"}, []string{nCountry, "Россия", nWeight, ""}),
			row(str("Россия"), unparsed(), unparsed(), absent()), nil},
		{30000009, "конфликт источников",
			card([]string{nCountry, "Россия", nItems, "2 шт", nWeight, "1.5 кг", nCert, "A-1"}, []string{nCountry, "Китай", nItems, "4 шт", nWeight, "2.5 кг", nCert, "B-2"}),
			row(str("Китай"), num(4), flt(1.5), str("B-2")),
			row(str("Китай"), num(2), flt(2.5), str("B-2"))},
		{30000010, "характеристика только в неприоритетном источнике", card([]string{nCountry, "Турция", nItems, "5 шт", nCert, "C-3"}, []string{nWeight, "3 кг"}),
			row(str("Турция"), num(5), flt(3), str("C-3")), nil},
		{30000011, "приоритетный источник не приводится к типу",
			card([]string{nItems, "3 шт", nWeight, "тяжёлый"}, []string{nCountry, "Китай", nItems, "много", nWeight, "2 кг"}),
			row(str("Китай"), unparsed(), unparsed(), absent()),
			row(str("Китай"), num(3), flt(2), absent())},
		{30000012, "одинаковое значение в обоих источниках",
			card([]string{nCountry, "Беларусь", nItems, "2 шт", nWeight, "1 кг"}, []string{nCountry, "Беларусь", nItems, "2 шт", nWeight, "1.0 кг"}),
			row(str("Беларусь"), num(2), flt(1), absent()), nil},
	}
	weightFirst, itemsFirst := New([]string{"weight_kg"}), New([]string{"items_in_pack"})
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			check := func(variant string, n *Normalizer, want []catalog.Cell) {
				got := n.Normalize(c.card)
				for i, k := range catalog.Keys() {
					if got[i] != want[i] {
						t.Errorf("%d, %s, %s: %+v, ожидалось %+v", c.article, variant, k.Name, got[i], want[i])
					}
				}
			}
			check("weight_kg", weightFirst, c.weightFirst)
			want := c.itemsFirst
			if want == nil {
				want = c.weightFirst
			}
			check("items_in_pack", itemsFirst, want)
		})
	}
}

func TestExtractFirstOccurrenceAndExactName(t *testing.T) {
	n := New(nil)
	c := Card{
		Specs: []Spec{{nItems, "1 шт"}, {nItems, "9 шт"}, {"страна-изготовитель", "Перу"}},
		SpecGroups: []SpecGroup{
			{Title: "Размеры и масса", Specs: []Spec{{nWeight, "2 кг"}}},
			{Title: "Ещё", Specs: []Spec{{nWeight, "7 кг"}, {nCountry, "Турция"}}},
		},
	}
	got := n.Normalize(c)
	want := row(str("Турция"), num(1), flt(2), absent())
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("ключ %d: %+v, ожидалось %+v", i, got[i], want[i])
		}
	}
}
