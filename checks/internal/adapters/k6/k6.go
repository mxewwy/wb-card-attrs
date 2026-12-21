// Package k6 даёт нагрузку сценария 21 внешним генератором: k6 run со сценарием
// scripts/load.js, если k6 есть в PATH.
package k6

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"

	"example.com/card-attrs/checks/internal/ports"
)

// Runner запускает k6 со сценарием ScriptPath против сервиса по адресу App.
type Runner struct {
	ScriptPath string // пустая строка отключает k6
	App        string
}

var _ ports.Load = Runner{}

func (r Runner) Script() string { return r.ScriptPath }

// Available сообщает, что k6 есть в PATH, а сценарий задан и лежит на диске.
func (r Runner) Available() bool {
	_, lookErr := exec.LookPath("k6")
	_, statErr := os.Stat(r.ScriptPath)
	return r.ScriptPath != "" && lookErr == nil && statErr == nil
}

// Run запускает k6 и разбирает отчёт --summary-export. При нарушении порогов
// k6 выходит с кодом 99, тогда числа проверяет сценарий.
func (r Runner) Run(ctx context.Context) (ports.LoadSummary, error) {
	k6, err := exec.LookPath("k6")
	if err != nil {
		return ports.LoadSummary{}, err
	}
	tmp, err := os.CreateTemp("", "k6-summary-*.json")
	if err != nil {
		return ports.LoadSummary{}, err
	}
	_ = tmp.Close()
	defer os.Remove(tmp.Name())
	cmd := exec.CommandContext(ctx, k6, "run", "--quiet", "--no-color", "--summary-export", tmp.Name(), "-e", "APP="+r.App, r.ScriptPath)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	runErr := cmd.Run()
	b, err := os.ReadFile(tmp.Name())
	if err != nil {
		return ports.LoadSummary{}, fmt.Errorf("отчёт k6: %w; вывод: %.400s", err, out.String())
	}
	s, err := ParseSummary(b)
	if err != nil {
		return s, err
	}
	if s.Requests == 0 {
		return s, fmt.Errorf("в отчёте k6 нет http_reqs; вывод: %.400s", out.String())
	}
	if runErr != nil {
		if ee, ok := errors.AsType[*exec.ExitError](runErr); ok && ee.ExitCode() == 99 { // пороги k6 не пройдены, числа проверяет сценарий
			return s, nil
		}
		return s, fmt.Errorf("k6: %w; вывод: %.400s", runErr, out.String())
	}
	return s, nil
}

// ParseSummary читает из отчёта k6 p95, долю неуспешных и число запросов.
// Числа читаются выборочно: рядом с ними в метрике лежит объект thresholds.
func ParseSummary(b []byte) (ports.LoadSummary, error) {
	var doc struct {
		Metrics map[string]map[string]json.RawMessage `json:"metrics"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return ports.LoadSummary{}, fmt.Errorf("отчёт k6: %w", err)
	}
	val := func(metric, field string) float64 {
		var v float64
		_ = json.Unmarshal(doc.Metrics[metric][field], &v) // нет метрики в отчёте значит 0, порог проверяет сценарий
		return v
	}
	return ports.LoadSummary{P95: val("http_req_duration", "p(95)"), Failed: val("http_req_failed", "value"), Requests: val("http_reqs", "count")}, nil
}
