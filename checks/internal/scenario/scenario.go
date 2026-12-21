// Package scenario прогоняет сценарии обеих проверок: выбор по -only
// и -stage, таймаут, пропуск, отчёт PASS, FAIL, SKIP и опрос до таймаута.
package scenario

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
)

// DefaultTimeout действует, если у сценария нет своего (контракт, раздел 6).
const DefaultTimeout = 60 * time.Second

// StageChaos помечает сценарии 26 и 27 с fault injection. Это не этап 4
// практики: число только убирает их из прогона -stage 3, они идут в полном
// прогоне с флагом -chaos.
const StageChaos = 4

type Scenario struct {
	Num   int
	Name  string
	Stage int // этап практики, 2 или 3, либо StageChaos
	// Setup включает сценарий этапа 2 в прогон этапа 3.
	Setup    bool
	Optional bool // факультативный сценарий контракта, флаг -optional
	Compose  bool // останавливает и запускает контейнеры, флаг -compose
	Chaos    bool // требует overlay с Toxiproxy, флаг -chaos
	Prereq   bool // без него следующие сценарии не имеют смысла
	Restart  bool // нужен рестарт ядра
	Files    bool // нужен доступ к каталогу снапшотов
	Timeout  time.Duration
	Run      func(ctx context.Context) error
}

// Result подводит итог прогона.
type Result struct {
	Passed, Failed, Skipped int
}

// InStage сообщает, что сценарий входит в прогон этапа: 2, 3 или 0 (все);
// сценарии со StageChaos входят только в полный прогон.
func InStage(stage int, s Scenario) bool {
	switch stage {
	case 2:
		return s.Stage == 2
	case 3:
		return s.Stage == 3 || s.Setup
	}
	return true
}

// Selected сообщает, что сценарий выбран списком only (имена или номера) и
// этапом; с onlyIgnoresStage непустой only не смотрит на этап.
func Selected(s Scenario, only []string, stage int, onlyIgnoresStage bool) bool {
	if len(only) > 0 {
		if !slices.Contains(only, s.Name) && !slices.Contains(only, strconv.Itoa(s.Num)) {
			return false
		}
		if onlyIgnoresStage {
			return true
		}
	}
	return InStage(stage, s)
}

// ParseOnly разбирает флаг -only: имена или номера через запятую.
func ParseOnly(only string) []string {
	var out []string
	for n := range strings.SplitSeq(only, ",") {
		if n = strings.TrimSpace(n); n != "" {
			out = append(out, n)
		}
	}
	return out
}

// Options выбирают сценарии и место для отчёта.
type Options struct {
	Only             []string
	Stage            int
	OnlyIgnoresStage bool
	// Skip решает, пропустить ли выбранный сценарий, и называет причину.
	Skip func(Scenario) (skip bool, reason string)
	// Note возвращает дополнение к строке PASS прошедшего сценария.
	Note      func() string
	NameWidth int // ширина колонки имени в отчёте
	Out       io.Writer
}

// Run выполняет выбранные сценарии по порядку и печатает отчёт. Если не
// прошёл сценарий с Prereq, следующие выбранные пропускаются.
func Run(ctx context.Context, list []Scenario, o Options) Result {
	var res Result
	blocked := ""
	for _, s := range list {
		if !Selected(s, o.Only, o.Stage, o.OnlyIgnoresStage) {
			continue
		}
		skip, reason := false, ""
		switch {
		case blocked != "":
			skip, reason = true, "не прошёл сценарий "+blocked
		case o.Skip != nil:
			skip, reason = o.Skip(s)
		}
		if skip {
			Skip(o.Out, o.NameWidth, s.Num, s.Name, reason)
			res.Skipped++
			continue
		}
		timeout := s.Timeout
		if timeout == 0 {
			timeout = DefaultTimeout
		}
		sctx, cancel := context.WithTimeout(ctx, timeout)
		start := time.Now()
		err := s.Run(sctx)
		cancel()
		if err != nil {
			Fail(o.Out, o.NameWidth, s.Num, s.Name, time.Since(start), err)
			res.Failed++
			if s.Prereq {
				blocked = s.Name
			}
			continue
		}
		note := ""
		if o.Note != nil {
			note = o.Note()
		}
		Pass(o.Out, o.NameWidth, s.Num, s.Name, time.Since(start), note)
		res.Passed++
	}
	Summary(o.Out, res)
	return res
}

// Pass печатает строку прошедшего сценария.
func Pass(w io.Writer, width, num int, name string, took time.Duration, note string) {
	_, _ = fmt.Fprintf(w, "PASS %2d %-*s %5.1fs%s\n", num, width, name, took.Seconds(), note)
}

// Fail печатает строку упавшего сценария с причиной.
func Fail(w io.Writer, width, num int, name string, took time.Duration, err error) {
	_, _ = fmt.Fprintf(w, "FAIL %2d %-*s %5.1fs  %v\n", num, width, name, took.Seconds(), err)
}

// Skip печатает строку пропущенного сценария; пустая причина не печатается.
func Skip(w io.Writer, width, num int, name, reason string) {
	if reason == "" {
		_, _ = fmt.Fprintf(w, "SKIP %2d %-*s\n", num, width, name)
		return
	}
	_, _ = fmt.Fprintf(w, "SKIP %2d %-*s %s\n", num, width, name, reason)
}

// Summary печатает итог прогона.
func Summary(w io.Writer, res Result) {
	_, _ = fmt.Fprintf(w, "\nпройдено %d, не пройдено %d, пропущено %d\n", res.Passed, res.Failed, res.Skipped)
}

// Poll вызывает cond с шагом step, пока она не вернёт true. Ошибка cond
// прерывает опрос, поэтому ошибку чтения, которая может пройти сама, cond
// запоминает как причину и возвращает false.
func Poll(ctx context.Context, timeout, step time.Duration, cond func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("таймаут %v", timeout)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("таймаут сценария: %w", ctx.Err())
		case <-time.After(step):
		}
	}
}
