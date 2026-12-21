// Package dataset описывает датасет проверки (контракт, раздел 1.1): события,
// файл бутстрапа, каталог ключей и ожидаемые ячейки. Ожидания записаны по
// таблицам контракта, а не взяты у шлюза, поэтому тесты шлюза сверяют с ними
// его каталог и нормализацию. Шлюз импортирует пакет только в тестах.
package dataset

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Имена характеристик курируемых ключей.
const (
	Country = "Страна-изготовитель"
	Items   = "Штук в упаковке"
	Weight  = "Масса с упаковкой"
	Cert    = "Номер сертификата"
)

// Группы spec_groups обычной карточки.
const (
	GroupCommon = "Основное"
	GroupSize   = "Размеры и масса"
)

// Состав датасета проверки.
const (
	FirstArticle = 30000001 // первый артикул файла бутстрапа
	Rows         = 1000     // строк в файле бутстрапа
	// BootstrapTime служит occurred_at всех строк бутстрапа.
	BootstrapTime = "2026-01-01T00:00:00Z"
)

// Countries обычных карточек.
var Countries = []string{"Китай", "Россия", "Беларусь", "Узбекистан", "Турция"}

// Spec хранит имя характеристики и сырое значение.
type Spec struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type SpecGroup struct {
	Title string `json:"title"`
	Specs []Spec `json:"specs"`
}

// Event повторяет тело события CardUpdated по схеме api/events.schema.json.
type Event struct {
	EventID       string
	SchemaVersion int
	Article       int64
	Version       int64
	OccurredAt    string
	Deleted       *bool
	Specs         []Spec
	SpecGroups    []SpecGroup
}

// wire задаёт постоянный порядок полей, чтобы файл бутстрапа совпадал
// побайтно. article это any, чтобы собрать тело с нарушением схемы.
type wire struct {
	EventID       string      `json:"event_id"`
	SchemaVersion any         `json:"schema_version,omitempty"`
	Article       any         `json:"article"`
	Version       int64       `json:"version"`
	OccurredAt    string      `json:"occurred_at"`
	Deleted       *bool       `json:"deleted,omitempty"`
	Specs         []Spec      `json:"specs"`
	SpecGroups    []SpecGroup `json:"spec_groups"`
}

// JSON сериализует событие без перевода строки в конце.
func (e Event) JSON() []byte { return e.JSONArticle(e.Article) }

// JSONArticle сериализует событие с другим значением article, например
// строкой для сценария 16.
func (e Event) JSONArticle(article any) []byte {
	w := wire{EventID: e.EventID, Article: article, Version: e.Version, OccurredAt: e.OccurredAt, Deleted: e.Deleted, Specs: e.Specs, SpecGroups: e.SpecGroups}
	if e.SchemaVersion != 0 {
		w.SchemaVersion = e.SchemaVersion
	}
	if w.Specs == nil {
		w.Specs = []Spec{}
	}
	if w.SpecGroups == nil {
		w.SpecGroups = []SpecGroup{}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(w); err != nil {
		panic(err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// S собирает список характеристик из пар "имя, значение".
func S(pairs ...string) []Spec {
	out := make([]Spec, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, Spec{pairs[i], pairs[i+1]})
	}
	return out
}

// G собирает одну группу "Основное" из пар "имя, значение".
func G(pairs ...string) []SpecGroup {
	if len(pairs) == 0 {
		return []SpecGroup{}
	}
	return []SpecGroup{{Title: GroupCommon, Specs: S(pairs...)}}
}

// New собирает событие schema_version 1 с заданными характеристиками;
// event_id выводится из артикула и версии: article*100 + version mod 100.
func New(article, version int64, occurredAt string, specs []Spec, groups []SpecGroup) Event {
	if specs == nil {
		specs = []Spec{}
	}
	if groups == nil {
		groups = []SpecGroup{}
	}
	return Event{
		EventID: fmt.Sprintf("00000000-0000-4000-8000-%012d", article*100+version%100), SchemaVersion: 1, Article: article, Version: version, OccurredAt: occurredAt,
		Specs: specs, SpecGroups: groups,
	}
}

// Card раскладывает характеристики карточки по источникам.
type Card struct {
	Specs      []Spec
	SpecGroups []SpecGroup
}

// Event собирает событие schema_version 1 с характеристиками карточки.
func (c Card) Event(article, version int64, occurredAt string) Event {
	return New(article, version, occurredAt, c.Specs, c.SpecGroups)
}

// Значения обычной карточки зависят от порядкового номера артикула в
// датасете: у FirstArticle номер 1.
const articleBase = FirstArticle - 1

// WeightOf возвращает вес обычной карточки артикула.
func WeightOf(article int64) float64 { return float64(1+(article-articleBase)%40) / 4 }

// ItemsOf возвращает количество в упаковке обычной карточки артикула.
func ItemsOf(article int64) int32 { return int32(1 + (article-articleBase)%6) }

// CountryOf возвращает страну обычной карточки артикула.
func CountryOf(article int64) string { return Countries[(article-articleBase)%5] }

// CertOf возвращает номер сертификата обычной карточки; он есть у каждой пятой.
func CertOf(article int64) (string, bool) {
	if (article-articleBase)%5 != 0 {
		return "", false
	}
	return "RU-D-CN-" + strconv.FormatInt(article, 10), true
}

// formatWeight записывает вес десятичной точкой без незначащих нулей.
func formatWeight(w float64) string { return strconv.FormatFloat(w, 'f', -1, 64) }

// BuildCard собирает карточку с курируемыми характеристиками на обычных местах
// и двумя посторонними: "Цвет" в specs и "Комплектация" в spec_groups.
// Пустой cert означает, что характеристики "Номер сертификата" нет.
func BuildCard(country, items, weight, cert string) Card {
	c := Card{
		Specs: []Spec{{"Цвет", "чёрный"}, {Items, items}},
		SpecGroups: []SpecGroup{
			{GroupCommon, []Spec{{Country, country}, {"Комплектация", "коробка"}}},
			{GroupSize, []Spec{{Weight, weight}}},
		},
	}
	if cert != "" {
		c.Specs = append(c.Specs, Spec{Cert, cert})
	}
	return c
}

// RegularCard собирает обычную карточку артикула. Непустой weight подменяет
// сырое значение веса ("9.5 кг").
func RegularCard(article int64, weight string) Card {
	if weight == "" {
		weight = formatWeight(WeightOf(article)) + " кг"
	}
	cert, _ := CertOf(article)
	return BuildCard(CountryOf(article), fmt.Sprintf("%d шт", ItemsOf(article)), weight, cert)
}

// WeightCard возвращает обычную карточку артикула с весом weight в кг.
func WeightCard(article int64, weight float64) Card {
	return RegularCard(article, formatWeight(weight)+" кг")
}

// ForeignCard возвращает карточку только с посторонними характеристиками.
func ForeignCard() Card {
	return Card{
		Specs:      []Spec{{"Цвет", "чёрный"}},
		SpecGroups: []SpecGroup{{GroupCommon, []Spec{{"Комплектация", "коробка"}}}},
	}
}

// LinkedCard выводит все значения карточки из версии v
// (сценарии 22 и 24): количество v, вес v + 0.5, страна Countries[v mod 5],
// сертификат "V-v".
func LinkedCard(v int64) Card {
	return BuildCard(Countries[v%5], fmt.Sprintf("%d шт", v), formatWeight(float64(v)+0.5)+" кг", fmt.Sprintf("V-%d", v))
}

// Regular собирает событие с RegularCard.
func Regular(article, version int64, occurredAt, weight string) Event {
	return RegularCard(article, weight).Event(article, version, occurredAt)
}

// Linked собирает событие с карточкой, связанной с версией v.
func Linked(article, v int64, occurredAt string) Event {
	return LinkedCard(v).Event(article, v, occurredAt)
}

// special описывает особый артикул: сырые характеристики по источникам (s это
// specs, g это spec_groups) и ожидаемые ячейки.
type special struct {
	s, g map[string]string // имя характеристики → сырое значение
	want []Cell            // при переопределении правила конфликта у weight_kg
	alt  map[int]Cell      // отличия при переопределении у items_in_pack
}

// specialCard раскладывает характеристики особого артикула в постоянном
// порядке: вес в группу "Размеры и масса", остальное в "Основное".
func specialCard(sp special) Card {
	c := ForeignCard()
	var size []Spec
	for _, name := range []string{Country, Items, Weight, Cert} {
		if v, ok := sp.s[name]; ok {
			c.Specs = append(c.Specs, Spec{name, v})
		}
		v, ok := sp.g[name]
		switch {
		case !ok:
		case name == Weight:
			size = append(size, Spec{name, v})
		default:
			c.SpecGroups[0].Specs = append(c.SpecGroups[0].Specs, Spec{name, v})
		}
	}
	if len(size) > 0 {
		c.SpecGroups = append(c.SpecGroups, SpecGroup{GroupSize, size})
	}
	return c
}

// Seq возвращает n артикулов подряд, начиная с from.
func Seq(from int64, n int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = from + int64(i)
	}
	return out
}

// InBootstrap сообщает, что артикул есть в файле бутстрапа.
func InBootstrap(article int64) bool {
	return article >= FirstArticle && article < FirstArticle+Rows
}

// Bootstrap возвращает файл бутстрапа: 1000 строк JSONL, версия 1, occurred_at
// BootstrapTime, event_id выводится из одного артикула. Его же пишет
// checks/cmd/check -bootstrap.
func Bootstrap() []byte {
	var buf bytes.Buffer
	for a := int64(FirstArticle); a < FirstArticle+Rows; a++ {
		c := RegularCard(a, "")
		if s, ok := specials[a]; ok {
			c = specialCard(s)
		}
		e := c.Event(a, 1, BootstrapTime)
		e.EventID = fmt.Sprintf("00000000-0000-4000-8000-%012d", a)
		buf.Write(e.JSON())
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

var (
	x100     = strings.Repeat("X", 100)
	nines100 = strings.Repeat("9", 100)
)
