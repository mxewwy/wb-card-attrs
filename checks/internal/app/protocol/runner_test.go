package protocol

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"example.com/card-attrs/checks/internal/adapters/localfs"
	"example.com/card-attrs/checks/internal/scenario"
)

// Таблица сценариев совпадает со снимками testdata/scenarios.golden и
// testdata/names.golden: номер, имя, этап, флаги и таймаут.
func TestScenariosGolden(t *testing.T) {
	var b strings.Builder
	for _, s := range New(Config{}).Scenarios() {
		timeout := s.Timeout
		if timeout == 0 {
			timeout = scenario.DefaultTimeout
		}
		fmt.Fprintf(&b, "%d %s stage=%d setup=%v prereq=%v restart=%v files=%v timeout=%v\n", s.Num, s.Name, s.Stage, s.Setup, s.Prereq, s.Restart, s.Files, timeout)
	}
	golden(t, "testdata/scenarios.golden", b.String())
	golden(t, "testdata/names.golden", strings.Join(Names(), "\n")+"\n")
}

// Выбор сценариев по -only и -stage и пропуск без рестарта и без доступа к
// каталогу снапшотов совпадают со снимком testdata/selection.golden.
func TestSelectionGolden(t *testing.T) {
	var b strings.Builder
	for _, stage := range []int{0, 2, 3} {
		for _, restart := range []bool{false, true} {
			for _, files := range []bool{false, true} {
				for _, only := range [][]string{nil, {"1"}, {"init", "13"}, {"snapshot_corrupted"}, {" 2"}} {
					cfg := Config{}
					if restart {
						cfg.Restart = func(context.Context) error { return nil }
					}
					if files {
						cfg.Files = localfs.SnapshotDir("x")
					}
					suite := New(cfg)
					var run, skip []string
					for _, s := range suite.Scenarios() {
						if !scenario.Selected(s, only, stage, false) {
							continue
						}
						if ok, reason := suite.Skip(s); ok {
							skip = append(skip, strconv.Itoa(s.Num)+" "+reason)
							continue
						}
						run = append(run, strconv.Itoa(s.Num))
					}
					fmt.Fprintf(&b, "stage=%d restart=%v files=%v only=%q: run [%s] skip [%s]\n", stage, restart, files, only, strings.Join(run, " "), strings.Join(skip, "; "))
				}
			}
		}
	}
	golden(t, "testdata/selection.golden", b.String())
}

func golden(t *testing.T, path, got string) {
	t.Helper()
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("%s:\n%s\nснимок:\n%s", path, got, want)
	}
}
