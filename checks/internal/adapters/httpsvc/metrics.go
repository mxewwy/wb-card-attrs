package httpsvc

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"example.com/card-attrs/checks/internal/domain/metrics"
)

// Metrics читает /metrics сервиса в текстовом формате Prometheus.
func (c *Client) Metrics(ctx context.Context) (metrics.Metrics, error) {
	r, err := Do(ctx, c.HTTP, http.MethodGet, c.App+"/metrics", nil, nil)
	if err != nil {
		return nil, fmt.Errorf("метрики: %w", err)
	}
	if r.Status != 200 {
		return nil, fmt.Errorf("метрики: код %d", r.Status)
	}
	return Parse(string(r.Body)), nil
}

// Parse разбирает текстовый формат: строки "имя{label="значение",...} число";
// комментарии и строки без числа пропускаются.
func Parse(text string) metrics.Metrics {
	var out metrics.Metrics
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		s := metrics.Series{Labels: map[string]string{}}
		var rest string
		if name, after, ok := strings.Cut(line, "{"); ok {
			// Значение label может содержать "}", поэтому граница набора label это последняя "}" в строке.
			labels, tail, ok := strings.CutLast(after, "}")
			if !ok {
				continue
			}
			s.Name = name
			parseLabels(labels, s.Labels)
			rest = strings.TrimSpace(tail)
		} else {
			name, after, ok := strings.Cut(line, " ")
			if !ok {
				continue
			}
			s.Name, rest = name, strings.TrimSpace(after)
		}
		if f := strings.Fields(rest); len(f) > 0 {
			v, err := strconv.ParseFloat(f[0], 64)
			if err != nil {
				continue
			}
			s.Value = v
			out = append(out, s)
		}
	}
	return out
}

func parseLabels(s string, into map[string]string) {
	for {
		name, rest, ok := strings.Cut(s, "=")
		if !ok {
			return
		}
		q, err := strconv.QuotedPrefix(rest) // экранирование значения label: \\, \" и \n, как в Go
		if err != nil {
			return
		}
		into[strings.TrimSpace(strings.TrimLeft(name, ", "))], _ = strconv.Unquote(q)
		s = rest[len(q):]
	}
}
