package contract

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// fakeSvc отдаёт ячейки бутстрапа по правилу конфликта override, а каталог по
// таблице контракта.
type fakeSvc struct {
	override string
	keys     string // тело GET /v1/keys
}

func (f *fakeSvc) Metrics(context.Context) (metrics.Metrics, error) {
	return metrics.Metrics{{Name: "dataset_rows", Value: 1000}}, nil
}

func (f *fakeSvc) Get(_ context.Context, path string) (ports.Response, error) {
	if path == "/v1/keys" {
		return ports.Response{Status: 200, Body: []byte(f.keys)}, nil
	}
	return ports.Response{Status: 404}, nil
}

func (f *fakeSvc) Post(context.Context, string, any, map[string]string) (ports.Response, error) {
	return ports.Response{}, errors.New("не нужен")
}

func (f *fakeSvc) Health(context.Context) (int, ports.Health, error) {
	return 200, ports.Health{Status: "ok", Kafka: "up"}, nil
}

func (f *fakeSvc) Batch(_ context.Context, articles []int64, keys []string) (*ports.Batch, error) {
	if len(keys) == 0 {
		keys = dataset.KeyNames()
	}
	d := &ports.Batch{Articles: articles, NotFound: []int{}, Encs: map[string]string{}, Rows: make([]ports.Cells, len(articles)),
		Raw: ports.Response{Status: 200, Header: map[string]string{"Content-Type": "application/json"}}}
	for _, k := range keys {
		d.Encs[k] = "x"
	}
	for p, a := range articles {
		c := dataset.BootstrapCells(a, f.override)
		if c == nil {
			d.NotFound = append(d.NotFound, p)
			continue
		}
		d.Rows[p] = cellsOf(c)
	}
	return d, nil
}

func (f *fakeSvc) State(_ context.Context, article int64) (ports.ArticleState, bool, error) {
	if !dataset.InBootstrap(article) {
		return ports.ArticleState{}, false, nil
	}
	return ports.ArticleState{Article: article, Version: 1, UpdatedAt: dataset.BootstrapTime}, true, nil
}

func (f *fakeSvc) ErrorCode([]byte) (string, int) { return "", 0 }

type fakeBroker struct{ ports.Broker }

func (fakeBroker) EndOffsets(_ context.Context, _ string, partitions int) (map[int]int64, error) {
	out := map[int]int64{}
	for p := range partitions {
		out[p] = 0
	}
	return out, nil
}

func catalogJSON(t *testing.T, mutate func([]map[string]string)) string {
	t.Helper()
	var keys []map[string]string
	for _, k := range dataset.Keys() {
		keys = append(keys, map[string]string{"key": k.Name, "type": string(k.Type), "encoding": string(k.Encoding), "source": k.Source, "description": "описание"})
	}
	if mutate != nil {
		mutate(keys)
	}
	b, err := json.Marshal(keys)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func fakeEnv(t *testing.T, out *strings.Builder, svc *fakeSvc) *Env {
	t.Helper()
	return &Env{Svc: svc, Broker: fakeBroker{},
		Variant: ports.Variant{ID: 1, BatchMax: 1000, Parts: 16, Keep: 3, Override: svc.override}, Stage: 2, Out: out}
}

// Прогон на сервисе-двойнике: готовность, чистота окружения, выбранные
// сценарии и формат отчёта.
func TestRunOnFake(t *testing.T) {
	var out strings.Builder
	e := fakeEnv(t, &out, &fakeSvc{override: dataset.KeyWeight, keys: catalogJSON(t, nil)})
	if code := Run(t.Context(), e, Options{Only: []string{"2", "resolve_conflict", "9"}}); code != 1 {
		t.Fatalf("код %d:\n%s", code, out.String())
	}
	got := regexp.MustCompile(` +\d+\.\ds`).ReplaceAllString(out.String(), " T")
	want := "вариант 1: batch_max 1000, PARTITIONS 16, SNAPSHOT_KEEP 3, specs важнее spec_groups у weight_kg\n" +
		"PASS  2 keys_catalog T\n" +
		"PASS  8 resolve_conflict T\n" +
		"FAIL  9 encodings T  состояние 30000101: в cells нет ключа country\n" +
		"\nпройдено 2, не пройдено 1, пропущено 0\n"
	if got != want {
		t.Errorf("отчёт:\n%s\nожидалось:\n%s", got, want)
	}
}

func TestResolveConflictBothRules(t *testing.T) {
	for _, override := range []string{dataset.KeyWeight, dataset.KeyItems} {
		var out strings.Builder
		e := fakeEnv(t, &out, &fakeSvc{override: override})
		if err := s08ResolveConflict(t.Context(), e); err != nil {
			t.Errorf("%s: %v", override, err)
		}
		// Сервис с другим правилом конфликта не проходит сценарий
		e.Variant.Override = map[string]string{dataset.KeyWeight: dataset.KeyItems, dataset.KeyItems: dataset.KeyWeight}[override]
		err := s08ResolveConflict(t.Context(), e)
		if err == nil || !strings.Contains(err.Error(), "specs важнее spec_groups у "+e.Variant.Override) {
			t.Errorf("%s: ожидалось падение, получено %v", override, err)
		}
	}
}

func TestKeysCatalogRejects(t *testing.T) {
	for want, mutate := range map[string]func([]map[string]string){
		"ключ items_in_pack: type, encoding, source": func(k []map[string]string) { k[1]["type"] = "float" },
		"пустой description":                         func(k []map[string]string) { k[3]["description"] = "" },
		"повторный ключ":                             func(k []map[string]string) { k[2]["key"] = "country" },
	} {
		var out strings.Builder
		err := s02KeysCatalog(t.Context(), fakeEnv(t, &out, &fakeSvc{keys: catalogJSON(t, mutate)}))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", want, err)
		}
	}
}

// Ячейки датасета в виде ответа API: целые как float64, ABSENT и UNPARSED без значения.
func TestCellsOf(t *testing.T) {
	c := cellsOf(dataset.BootstrapCells(30000002, dataset.KeyWeight))
	if c[dataset.KeyCountry] != ports.Present("") || c[dataset.KeyItems] != (ports.Cell{Status: "present", Value: 1.0}) || c[dataset.KeyCert] != ports.Present("") {
		t.Fatalf("%v", c)
	}
	c = cellsOf(dataset.BootstrapCells(30000004, dataset.KeyWeight))
	for _, k := range catalogKeys {
		if c[k] != ports.Unparsed {
			t.Fatalf("%s: %v", k, c[k])
		}
	}
	if s := cellsOf(dataset.BootstrapCells(30000003, dataset.KeyWeight))[dataset.KeyWeight].String(); s != "ABSENT" {
		t.Fatal(s)
	}
}
