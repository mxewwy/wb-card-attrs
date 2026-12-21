package scenario

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// Формат отчёта совпадает со снимком testdata/format.golden: на него
// опираются материалы трека.
func TestFormatGolden(t *testing.T) {
	var out strings.Builder
	ok := func(context.Context) error { return nil }
	bad := func(context.Context) error { return errors.New("ожидалось 200") }

	// checks/cmd/check: колонка имени 24, без дополнений к PASS; пустая причина пропуска не печатается
	Fail(&out, 24, 1, "health", 61250*time.Millisecond, errors.New("/health не ответил"))
	check := []Scenario{
		{Num: 2, Name: "keys_catalog", Stage: 2, Run: ok},
		{Num: 3, Name: "batch_validation", Stage: 2, Run: bad},
		{Num: 18, Name: "restart_from_snapshot", Stage: 3, Compose: true, Run: ok},
	}
	res := Run(t.Context(), check, Options{NameWidth: 24, Out: &out, OnlyIgnoresStage: true,
		Skip: func(s Scenario) (bool, string) { return s.Compose, "" }})
	if res != (Result{Passed: 1, Failed: 1, Skipped: 1}) {
		t.Errorf("check: %+v", res)
	}

	// checks/cmd/corecheck: колонка имени 22, причина пропуска, дополнение к PASS,
	// пропуск после упавшего сценария с Prereq
	core := []Scenario{
		{Num: 4, Name: "bootstrap", Stage: 2, Run: ok},
		{Num: 13, Name: "restart_load", Stage: 3, Restart: true, Run: ok},
		{Num: 9, Name: "apply_versions", Stage: 3, Prereq: true, Run: bad},
		{Num: 10, Name: "consistent_read", Stage: 3, Restart: true, Run: ok},
	}
	notes := []string{"  бутстрап 12 мкс"}
	res = Run(t.Context(), core, Options{NameWidth: 22, Out: &out,
		Note: func() string { n := notes[0]; notes[0] = ""; return n },
		Skip: func(s Scenario) (bool, string) {
			if s.Restart {
				return true, "нужен рестарт ядра; режим без рестартов"
			}
			return false, ""
		}})
	if res != (Result{Passed: 1, Failed: 1, Skipped: 2}) {
		t.Errorf("corecheck: %+v", res)
	}
	want, err := os.ReadFile("testdata/format.golden")
	if err != nil {
		t.Fatal(err)
	}
	if out.String() != string(want) {
		t.Errorf("отчёт:\n%s\nожидалось:\n%s", out.String(), want)
	}
}

func TestSelected(t *testing.T) {
	s := Scenario{Num: 11, Name: "metrics_present", Stage: 2, Setup: true}
	for _, c := range []struct {
		only   []string
		stage  int
		ignore bool
		want   bool
	}{
		{nil, 0, false, true}, {nil, 2, false, true}, {nil, 3, false, true},
		{[]string{"11"}, 0, false, true}, {[]string{"metrics_present"}, 3, false, true},
		{[]string{"12"}, 0, false, false}, {[]string{" 11"}, 0, false, false},
		{[]string{"11"}, 3, true, true},
	} {
		if got := Selected(s, c.only, c.stage, c.ignore); got != c.want {
			t.Errorf("%+v: %v", c, got)
		}
	}
	s4 := Scenario{Num: 26, Name: "broker_latency", Stage: StageChaos}
	if InStage(2, s4) || InStage(3, s4) || !InStage(0, s4) {
		t.Error("сценарий со StageChaos входит только в полный прогон")
	}
	if Selected(s4, []string{"26"}, 3, false) || !Selected(s4, []string{"26"}, 3, true) {
		t.Error("only и этап")
	}
}

// Таймаут сценария по умолчанию 60 секунд, свой таймаут у сценария важнее.
func TestTimeout(t *testing.T) {
	var got []time.Duration
	probe := func(ctx context.Context) error {
		d, _ := ctx.Deadline()
		got = append(got, time.Until(d).Round(time.Second))
		return nil
	}
	Run(t.Context(), []Scenario{{Num: 1, Name: "a", Run: probe}, {Num: 2, Name: "b", Timeout: 120 * time.Second, Run: probe}}, Options{Out: &strings.Builder{}})
	if len(got) != 2 || got[0] != DefaultTimeout || got[1] != 120*time.Second {
		t.Fatalf("%v", got)
	}
}

func TestParseOnly(t *testing.T) {
	if got := ParseOnly(" 4 , keys_catalog,,"); len(got) != 2 || got[0] != "4" || got[1] != "keys_catalog" {
		t.Fatalf("%q", got)
	}
	if got := ParseOnly(" , "); got != nil {
		t.Fatalf("%q", got)
	}
}
