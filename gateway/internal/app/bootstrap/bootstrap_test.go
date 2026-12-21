package bootstrap

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/card-attrs/gateway/internal/adapters/out/coregrpc"
	"example.com/card-attrs/gateway/internal/coretest"
	"example.com/card-attrs/gateway/internal/domain/apply"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// quiet возвращает контекст теста с логгером, который ничего не пишет.
func quiet(t *testing.T) context.Context {
	t.Helper()
	return ports.WithLogger(t.Context(), slog.New(slog.DiscardHandler))
}

var norm = normalize.New([]string{"weight_kg"})

// core поднимает двойник ядра и передаёт ему каталог.
func core(t *testing.T) *coregrpc.Client {
	t.Helper()
	c := coretest.Start(t, t.TempDir()).Client
	if _, err := c.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func state(t *testing.T, c *coregrpc.Client, article int64) ports.StateResult {
	t.Helper()
	st, err := c.State(t.Context(), article)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func writeFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bootstrap.jsonl")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadContractDataset(t *testing.T) {
	path := writeFile(t, string(dataset.Bootstrap()))
	c := core(t)
	counts := map[string]int{}
	cards := 0
	res, err := Load(quiet(t), c, path, norm, func(cells []catalog.Cell) {
		cards++
		for i, k := range catalog.Keys() {
			counts[k.Name+"/"+cells[i].Status.String()]++
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if res != (Result{Lines: 1000, Applied: 1000, Rows: 1000}) || cards != 1000 {
		t.Fatalf("итог %+v, карточек через нормализацию %d", res, cards)
	}
	// Сценарий 7 контракта: сумма по трём статусам равна 1000 для каждого ключа.
	for _, k := range catalog.Keys() {
		if sum := counts[k.Name+"/present"] + counts[k.Name+"/absent"] + counts[k.Name+"/unparsed"]; sum != 1000 {
			t.Errorf("ключ %s: через нормализацию прошло %d ячеек", k.Name, sum)
		}
	}
	stats, err := c.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	total := int64(0)
	for _, cb := range stats.ColumnBytes {
		total += cb.Bytes
	}
	if per := float64(total) / float64(stats.BaseRows); per <= 0 || per > 64 {
		t.Errorf("байт на строку %.1f: цель контракта не больше 64", per)
	}

	// Обычная карточка из примера контракта: 30000105 это "Китай", 4, 6.5 и RU-D-CN-30000105.
	row := state(t, c, 30000105)
	if !row.Found {
		t.Fatal("артикул 30000105 не найден")
	}
	cells := row.Cells
	if cells[0].Str != "Китай" || cells[1].Int != 4 || cells[2].Float != 6.5 || cells[3].Str != "RU-D-CN-30000105" {
		t.Errorf("30000105: %+v", cells)
	}
	for i, cell := range cells {
		if cell.Status != catalog.Present {
			t.Errorf("30000105, колонка %d: %v", i, cell.Status)
		}
	}
	if row.Version != 1 || row.UpdatedAt.UnixNano() != 1767225600e9 {
		t.Errorf("версия %d, updated_at %d", row.Version, row.UpdatedAt.UnixNano())
	}
	if c := state(t, c, 30000101).Cells; c[0].Str != "Россия" || c[1].Int != 6 || c[2].Float != 5.5 || c[3].Status != catalog.Absent {
		t.Errorf("30000101: %+v", c)
	}
	// Особые артикулы: законный ноль и конфликт источников.
	if c := state(t, c, 30000001).Cells; c[1].Status != catalog.Present || c[1].Int != 0 || c[2].Status != catalog.Present || c[2].Float != 0 {
		t.Errorf("30000001: %+v", c)
	}
	if c := state(t, c, 30000009).Cells; c[0].Str != "Китай" || c[1].Int != 4 || c[2].Float != 1.5 || c[3].Str != "B-2" {
		t.Errorf("30000009: %+v", c)
	}
	if state(t, c, 39000001).Found {
		t.Error("артикул 39000001 не существует никогда")
	}
}

func TestLoadSkipsBadLinesAndAppliesVersionRule(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	input := strings.Join([]string{
		string(dataset.Regular(30000013, 1, dataset.BootstrapTime, "").JSON()),
		``,
		`{"event_id": "x"`,
		`{"schema_version":1,"event_id":"e","article":"abc","version":1,"occurred_at":"2026-01-01T00:00:00Z"}`,
		string(dataset.Regular(30000014, 3, dataset.BootstrapTime, "3 кг").JSON()),
		string(dataset.Regular(30000014, 2, dataset.BootstrapTime, "2 кг").JSON()),
		string(dataset.Regular(30000014, 3, dataset.BootstrapTime, "9 кг").JSON()),
		`{"schema_version":2,"deleted":true,"event_id":"e","article":30000015,"version":4,"occurred_at":"2026-01-01T00:00:00Z"}`,
	}, "\n")
	c := core(t)
	normalized := 0
	ctx := ports.WithLogger(t.Context(), log)
	res, err := Load(ctx, c, writeFile(t, input), norm, func([]catalog.Cell) { normalized++ })
	if err != nil {
		t.Fatal(err)
	}
	if res != (Result{Lines: 7, Applied: 3, Skipped: 4, Rows: 2}) || normalized != 2 {
		t.Errorf("итог %+v, нормализовано %d", res, normalized)
	}
	if row := state(t, c, 30000014); row.Version != 3 || row.Cells[2].Float != 3 {
		t.Errorf("30000014: %+v", row)
	}
	// Версия удалённого артикула известна ядру: событие той же версии это duplicate.
	ap, err := c.Apply(t.Context(), []*catalog.Row{{Article: 30000015, Version: 4, Deleted: true}}, nil)
	if err != nil || ap.Results[0] != apply.Duplicate || ap.KnownVersions[0] != 4 {
		t.Errorf("версия удалённого артикула: %+v, %v", ap, err)
	}
	if got := strings.Count(logs.String(), `"event":"bootstrap"`); got != 2 {
		t.Errorf("записей о пропущенных строках %d, ожидалось 2: %s", got, logs.String())
	}
	if !strings.Contains(logs.String(), `"reason":"invalid_json"`) || !strings.Contains(logs.String(), `"reason":"schema_violation"`) {
		t.Errorf("в логе нет причин пропуска: %s", logs.String())
	}
}

func TestLoadErrors(t *testing.T) {
	if _, err := Load(quiet(t), core(t), filepath.Join(t.TempDir(), "none.jsonl"), norm, nil); err == nil {
		t.Error("отсутствующий файл должен давать ошибку")
	}
	long := strings.Repeat("x", maxLineBytes+1)
	if _, err := Read(quiet(t), strings.NewReader(long), norm, func(*catalog.Row) error { return nil }); err == nil {
		t.Error("слишком длинная строка должна давать ошибку")
	}
	res, err := Load(quiet(t), core(t), writeFile(t, ""), norm, nil)
	if err != nil || res.Rows != 0 || res.Lines != 0 {
		t.Errorf("пустой файл: %v, %+v", err, res)
	}
}
