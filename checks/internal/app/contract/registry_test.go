package contract

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"example.com/card-attrs/checks/internal/scenario"
)

// Таблица сценариев совпадает со снимком testdata/scenarios.golden: номер,
// имя, этап, флаги и таймаут.
func TestScenariosGolden(t *testing.T) {
	var b strings.Builder
	for _, s := range Scenarios(&Env{}) {
		timeout := s.Timeout
		if timeout == 0 {
			timeout = scenario.DefaultTimeout
		}
		fmt.Fprintf(&b, "%d %s stage=%d optional=%v compose=%v chaos=%v timeout=%v\n", s.Num, s.Name, s.Stage, s.Optional, s.Compose, s.Chaos, timeout)
	}
	want, err := os.ReadFile("testdata/scenarios.golden")
	if err != nil {
		t.Fatal(err)
	}
	if b.String() != string(want) {
		t.Errorf("таблица сценариев:\n%s\nснимок:\n%s", b.String(), want)
	}
}

// Выбор сценариев флагами -stage, -optional, -compose, -chaos и -only
// совпадает со снимком testdata/selection.golden.
func TestSelectionGolden(t *testing.T) {
	list := Scenarios(&Env{})
	var b strings.Builder
	for _, stage := range []int{0, 2, 3} {
		for _, optional := range []bool{false, true} {
			for _, compose := range []bool{false, true} {
				for _, chaos := range []bool{false, true} {
					for _, only := range []string{"", "1", "13,health", "18", "26", " 4 , keys_catalog,", "batch_ok, 99"} {
						o := Options{Only: scenario.ParseOnly(only), Optional: optional, Compose: compose, Chaos: chaos}
						var run, skip []string
						for _, s := range list {
							if !scenario.Selected(s, o.Only, stage, true) {
								continue
							}
							if skipReason(s, o) != "" {
								skip = append(skip, strconv.Itoa(s.Num))
								continue
							}
							run = append(run, strconv.Itoa(s.Num))
						}
						fmt.Fprintf(&b, "stage=%d optional=%v compose=%v chaos=%v only=%q: run [%s] skip [%s]\n", stage, optional, compose, chaos, only, strings.Join(run, " "), strings.Join(skip, " "))
					}
				}
			}
		}
	}
	want, err := os.ReadFile("testdata/selection.golden")
	if err != nil {
		t.Fatal(err)
	}
	if b.String() != string(want) {
		t.Errorf("выбор сценариев расходится со снимком:\n%s", b.String())
	}
}

// Номера, имена и этапы сценариев совпадают с таблицами раздела 6 контракта.
func TestMatchesContract(t *testing.T) {
	doc, err := os.ReadFile("../../../../docs/verification-contract.md")
	if err != nil {
		t.Fatal(err)
	}
	text := string(doc)
	if i := strings.Index(text, "## 6. "); i >= 0 {
		text = text[i:]
	}
	if i := strings.Index(text, "\n## 7. "); i >= 0 {
		text = text[:i]
	}
	row := regexp.MustCompile("(?m)^\\| (\\d+) \\| `([a-z_0-9]+)` \\| (\\d) \\|")
	got := map[int][2]string{}
	for _, m := range row.FindAllStringSubmatch(text, -1) {
		n, _ := strconv.Atoi(m[1])
		got[n] = [2]string{m[2], m[3]}
	}
	list := Scenarios(&Env{})
	if len(got) != len(list) {
		t.Fatalf("в разделе 6 контракта %d сценариев, в таблице проверки %d", len(got), len(list))
	}
	for _, s := range list {
		stage := s.Stage
		if stage == 4 { // факультативные этапа 3 с fault injection
			stage = 3
		}
		if w := got[s.Num]; w != [2]string{s.Name, strconv.Itoa(stage)} {
			t.Errorf("сценарий %d: в проверке %s этапа %d, в контракте %q этапа %q", s.Num, s.Name, stage, w[0], w[1])
		}
	}
}

// Строка SKIP называет флаги, без которых сценарий не выполняется.
func TestSkipReason(t *testing.T) {
	byNum := map[int]scenario.Scenario{}
	for _, s := range Scenarios(&Env{}) {
		byNum[s.Num] = s
	}
	for _, c := range []struct {
		num  int
		o    Options
		want string
	}{
		{18, Options{}, "нужен флаг -compose"},
		{19, Options{Compose: true}, "нужен флаг -optional"},
		{23, Options{}, "нужны флаги -optional и -compose"},
		{26, Options{Optional: true, Compose: true}, "нужен флаг -chaos"},
		{26, Options{Optional: true, Compose: true, Chaos: true}, ""},
		{26, Options{Only: []string{"26"}}, ""},
		{1, Options{}, ""},
	} {
		if got := skipReason(byNum[c.num], c.o); got != c.want {
			t.Errorf("сценарий %d, %+v: %q, ожидалось %q", c.num, c.o, got, c.want)
		}
	}
}
