package apply

import (
	"bytes"
	"testing"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/internal/dataset"
)

var sinkRow *catalog.Row

// Путь события в шлюзе без брокера и ядра: разбор и нормализация строк файла
// бутстрапа по кругу; MB/s по средней длине события. Запуск: make bench.
func BenchmarkParseNormalize(b *testing.B) {
	n := normalize.New([]string{"weight_kg"})
	lines := bytes.Split(bytes.TrimSpace(dataset.Bootstrap()), []byte("\n"))
	total := 0
	for _, l := range lines {
		total += len(l)
	}
	b.SetBytes(int64(total / len(lines)))
	i := 0
	for b.Loop() {
		ev, err := event.Parse(lines[i%len(lines)])
		if err != nil {
			b.Fatal(err)
		}
		sinkRow = Row(ev, n)
		i++
	}
	b.ReportMetric(float64(total)/float64(len(lines)), "B/event")
}
