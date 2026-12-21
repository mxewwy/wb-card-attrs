// Package metrics хранит снимок /metrics и проверяет правило "ожидание прироста"
// (контракт, раздел 4). Текстовый формат Prometheus разбирает адаптер promtext.
package metrics

import (
	"fmt"
	"slices"
	"strings"
)

type Series struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Metrics хранит снимок /metrics.
type Metrics []Series

// matches сравнивает серию с парами label, значение; с anyValue пустое
// значение в паре требует только наличия label.
func matches(s Series, name string, labels []string, anyValue bool) bool {
	if s.Name != name {
		return false
	}
	for i := 0; i+1 < len(labels); i += 2 {
		v, has := s.Labels[labels[i]]
		if anyValue && (!has || labels[i+1] != "" && v != labels[i+1]) || !anyValue && v != labels[i+1] {
			return false
		}
	}
	return true
}

// Sum возвращает сумму серий метрики с заданными парами label, значение.
func (m Metrics) Sum(name string, labels ...string) float64 {
	t := 0.0
	for _, s := range m {
		if matches(s, name, labels, false) {
			t += s.Value
		}
	}
	return t
}

// Has сообщает, что есть серия метрики с заданными парами label, значение.
func (m Metrics) Has(name string, labels ...string) bool {
	return slices.ContainsFunc(m, func(s Series) bool { return matches(s, name, labels, false) })
}

// HasLabels сообщает, что есть серия метрики с заданными label; пустое
// значение в паре подходит под любое.
func (m Metrics) HasLabels(name string, labels ...string) bool {
	return slices.ContainsFunc(m, func(s Series) bool { return matches(s, name, labels, true) })
}

// Delta задаёт ожидаемый прирост метрики. AtLeast смягчает точное равенство до "не меньше".
type Delta struct {
	Name    string
	Labels  []string
	Want    float64
	AtLeast bool
}

// Inc ожидает прирост want метрики name с парами label, значение.
func Inc(want float64, name string, labels ...string) Delta {
	return Delta{Name: name, Labels: labels, Want: want}
}

func (x Delta) String() string {
	var l []string
	for i := 0; i+1 < len(x.Labels); i += 2 {
		l = append(l, fmt.Sprintf("%s=%q", x.Labels[i], x.Labels[i+1]))
	}
	if len(l) == 0 {
		return x.Name
	}
	return x.Name + "{" + strings.Join(l, ",") + "}"
}

// CheckDeltas сравнивает приросты от before до last с ожиданием. Пока final
// ложно, достаточно достичь каждого прироста; с final лишний прирост это
// ошибка, если нет AtLeast. Отрицательный прирост достигнут, когда метрика
// опустилась до него или ниже.
func CheckDeltas(before, last Metrics, final bool, want []Delta) error {
	for _, w := range want {
		got := last.Sum(w.Name, w.Labels...) - before.Sum(w.Name, w.Labels...)
		reached := got >= w.Want
		if w.Want < 0 {
			reached = got <= w.Want
		}
		if !reached || (final && !w.AtLeast && got != w.Want) {
			return fmt.Errorf("прирост %v: получено %+g, ожидалось %+g", w, got, w.Want)
		}
	}
	return nil
}
