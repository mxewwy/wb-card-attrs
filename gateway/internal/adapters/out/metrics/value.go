package metrics

import (
	"strings"

	dto "github.com/prometheus/client_model/go"
)

// Value читает значение серии для тестов: счётчик, gauge или _count и _sum
// гистограммы. labels это пары "имя, значение"; false, если серии нет.
func (r *Registry) Value(name string, labels ...string) (float64, bool) {
	families, err := r.reg.Gather()
	if err != nil {
		return 0, false
	}
	for _, f := range families {
		base, suffix := name, ""
		if f.GetType() == dto.MetricType_HISTOGRAM {
			for _, s := range []string{"_count", "_sum"} {
				if before, ok := strings.CutSuffix(name, s); ok {
					base, suffix = before, s
				}
			}
		}
		if f.GetName() != base {
			continue
		}
		for _, m := range f.GetMetric() {
			if !matches(m, labels) {
				continue
			}
			switch {
			case m.Counter != nil:
				return m.Counter.GetValue(), true
			case m.Gauge != nil:
				return m.Gauge.GetValue(), true
			case m.Histogram != nil && suffix == "_count":
				return float64(m.Histogram.GetSampleCount()), true
			case m.Histogram != nil && suffix == "_sum":
				return m.Histogram.GetSampleSum(), true
			}
		}
	}
	return 0, false
}

func matches(m *dto.Metric, labels []string) bool {
	if len(m.GetLabel()) != len(labels)/2 {
		return false
	}
	for i := 0; i+1 < len(labels); i += 2 {
		found := false
		for _, l := range m.GetLabel() {
			if l.GetName() == labels[i] && l.GetValue() == labels[i+1] {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}
