// Package normalize превращает сырые характеристики карточки в типизированные
// ячейки ключей каталога: EXTRACT, RESOLVE, NORMALIZE, TYPE, STATUS (контракт,
// раздел 1.1). Конвейер общий для бутстрапа и событий.
package normalize

import (
	"strconv"
	"strings"
	"unicode"

	"example.com/card-attrs/gateway/internal/domain/catalog"
)

// Spec хранит имя характеристики и сырое значение строкой.
type Spec struct {
	Name  string
	Value string
}

type SpecGroup struct {
	Title string
	Specs []Spec
}

// Card держит сырые характеристики карточки из события.
type Card struct {
	Specs      []Spec
	SpecGroups []SpecGroup
}

// Normalizer хранит правило разрешения конфликта по каждому ключу каталога.
type Normalizer struct {
	specsFirst []bool
}

// New создаёт нормализатор. specsFirst перечисляет ключи, для которых specs
// важнее spec_groups (RESOLVE_SPECS_FIRST); имена ключей проверяет config.
func New(specsFirst []string) *Normalizer {
	n := &Normalizer{specsFirst: make([]bool, catalog.Len())}
	for _, name := range specsFirst {
		if i, ok := catalog.Index(name); ok {
			n.specsFirst[i] = true
		}
	}
	return n
}

// Normalize возвращает по ячейке на каждый ключ каталога в порядке колонок.
func (n *Normalizer) Normalize(c Card) []catalog.Cell {
	cells := make([]catalog.Cell, catalog.Len())
	for i, k := range catalog.Keys() {
		fromSpecs, inSpecs := extractSpecs(c.Specs, k.Source)
		fromGroups, inGroups := extractSpecGroups(c.SpecGroups, k.Source)
		raw, found := resolve(fromSpecs, inSpecs, fromGroups, inGroups, n.specsFirst[i])
		if !found {
			continue // STATUS: характеристики нет ни в одном источнике, ячейка остаётся ABSENT
		}
		cells[i] = typed(k.Type, raw)
	}
	return cells
}

// extractSpecs выполняет шаг EXTRACT для плоского списка: первое вхождение имени.
func extractSpecs(specs []Spec, name string) (string, bool) {
	for _, s := range specs {
		if s.Name == name {
			return s.Value, true
		}
	}
	return "", false
}

// extractSpecGroups ищет первое вхождение по всем группам.
func extractSpecGroups(groups []SpecGroup, name string) (string, bool) {
	for _, g := range groups {
		if v, ok := extractSpecs(g.Specs, name); ok {
			return v, true
		}
	}
	return "", false
}

// resolve выполняет шаг RESOLVE: при двух источниках берёт spec_groups, при
// specsFirst specs. Второй источник не подставляется, даже если выбранное
// значение потом не приведётся к типу.
func resolve(fromSpecs string, inSpecs bool, fromGroups string, inGroups bool, specsFirst bool) (string, bool) {
	switch {
	case inSpecs && inGroups:
		if specsFirst {
			return fromSpecs, true
		}
		return fromGroups, true
	case inSpecs:
		return fromSpecs, true
	case inGroups:
		return fromGroups, true
	default:
		return "", false
	}
}

// typed проводит найденное значение через шаги NORMALIZE, TYPE и STATUS.
func typed(t catalog.Type, raw string) catalog.Cell {
	s := strings.TrimSpace(raw)
	switch t {
	case catalog.TypeString:
		if len(s) > catalog.MaxStringBytes {
			return catalog.Cell{Status: catalog.Unparsed}
		}
		return catalog.Cell{Status: catalog.Present, Str: s}
	case catalog.TypeInt:
		lit, fraction, ok := parseNumber(s)
		if !ok || fraction {
			return catalog.Cell{Status: catalog.Unparsed}
		}
		v, err := strconv.ParseInt(lit, 10, 32)
		if err != nil {
			return catalog.Cell{Status: catalog.Unparsed}
		}
		return catalog.Cell{Status: catalog.Present, Int: int32(v)}
	case catalog.TypeFloat:
		lit, _, ok := parseNumber(s)
		if !ok {
			return catalog.Cell{Status: catalog.Unparsed}
		}
		v, err := strconv.ParseFloat(lit, 64)
		if err != nil {
			return catalog.Cell{Status: catalog.Unparsed}
		}
		return catalog.Cell{Status: catalog.Present, Float: v}
	default:
		return catalog.Cell{Status: catalog.Unparsed}
	}
}

// parseNumber разбирает число с необязательной единицей по грамматике
// контракта, раздел 1.1. Возвращает литерал с десятичной точкой без единицы и
// признак дробной части. Вход уже без пробелов по краям.
func parseNumber(s string) (literal string, fraction bool, ok bool) {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == digits {
		return "", false, false
	}
	literal = s[:i]
	if i+1 < len(s) && (s[i] == '.' || s[i] == ',') && s[i+1] >= '0' && s[i+1] <= '9' {
		j := i + 1
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
		}
		literal += "." + s[i+1:j]
		fraction = true
		i = j
	}
	unit := strings.TrimLeftFunc(s[i:], unicode.IsSpace)
	if unit != "" && !isUnit(unit) {
		return "", false, false
	}
	return literal, fraction, true
}

// isUnit проверяет единицу: одно слово из букв, возможно с точкой ("шт.").
func isUnit(s string) bool {
	s = strings.TrimSuffix(s, ".")
	if s == "" {
		return false
	}
	for _, r := range s {
		if !unicode.IsLetter(r) {
			return false
		}
	}
	return true
}
