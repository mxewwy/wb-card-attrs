// Package apply собирает строку датасета из события и называет исходы его
// обработки. Решение по версии принимает ядро.
package apply

import (
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/domain/normalize"
)

// Result называет исход обработки сообщения; то же значение идёт в label result метрики
// consumer_events_total.
type Result string

// Исходы обработки.
const (
	Applied   Result = "applied"
	Duplicate Result = "duplicate"
	Stale     Result = "stale"
	Error     Result = "error"
)

// Row собирает строку датасета из события. Событие несёт карточку целиком:
// отсутствующая характеристика становится ABSENT. Событие с deleted даёт
// надгробие только с версией.
func Row(ev *event.CardUpdated, n *normalize.Normalizer) *catalog.Row {
	r := &catalog.Row{Article: ev.Article, Version: ev.Version, UpdatedAt: ev.OccurredAt.UnixNano(), Deleted: ev.Deleted}
	if ev.Deleted {
		r.Cells = make([]catalog.Cell, catalog.Len())
		return r
	}
	r.Cells = n.Normalize(ev.Card)
	return r
}
