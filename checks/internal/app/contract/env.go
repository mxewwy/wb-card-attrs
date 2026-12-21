// Package contract содержит сценарии проверяющего скрипта по
// docs/verification-contract.md, раздел 6, файл на сценарий. Сервис для них
// чёрный ящик, доступ идёт через порты из ports.
package contract

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/checks/internal/scenario"
	"example.com/card-attrs/internal/dataset"
)

const nameWidth = 24

// Env держит порты, вариант кейса и состояние между сценариями.
type Env struct {
	Svc        ports.Service
	Broker     ports.Broker
	Containers ports.Containers
	Snapshots  ports.Snapshots
	Faults     ports.Faults
	Load       ports.Load
	Variant    ports.Variant
	Stage      int // 0 полный прогон, 2 или 3 прогон этапа
	Out        io.Writer

	clean     bool // проверка чистоты окружения пройдена в этом запуске
	published bool // скрипт уже публиковал события в этом запуске
	// rows это собственная модель датасета скрипта: число видимых артикулов.
	// Версии и ячейки сценарии проверяют по своим артикулам сами.
	rows    int
	startup startupObs
}

// full сообщает, что проверяется асинхронный путь: прогон этапа 3 или полный.
func (e *Env) full() bool { return e.Stage != 2 }

func (e *Env) printf(format string, args ...any) {
	_, _ = fmt.Fprintf(e.Out, format, args...)
}

// Options выбирают сценарии прогона.
type Options struct {
	Only         []string // имена или номера сценариев; непустой список выбирает их без учёта этапа и флагов
	Optional     bool     // факультативные сценарии 19-25
	Compose      bool     // сценарии 18, 23 и 25 с остановкой контейнеров
	Chaos        bool     // сценарии 26 и 27 с fault injection
	NoCleanCheck bool     // не проверять чистоту окружения
}

// Run проверяет готовность и чистоту окружения, выполняет выбранные сценарии
// и возвращает код выхода: 1, если есть упавшие или окружение не готово.
func Run(ctx context.Context, e *Env, o Options) int {
	v := e.Variant
	e.printf("вариант %d: batch_max %d, PARTITIONS %d, SNAPSHOT_KEEP %d, specs важнее spec_groups у %s\n", v.ID, v.BatchMax, v.Parts, v.Keep, v.Override)
	e.rows = dataset.Rows

	e.startup = e.observeStartup(ctx)
	if !e.startup.ready {
		scenario.Fail(e.Out, nameWidth, 1, "health", e.startup.took, e.startup.err)
		e.printf("\nсервис не готов, сценарии не выполнялись\n")
		return 1
	}
	if o.NoCleanCheck {
		if m, err := e.Svc.Metrics(ctx); err == nil {
			e.rows = int(m.Sum("dataset_rows"))
		}
	} else {
		if err := e.checkClean(ctx); err != nil {
			e.printf("окружение не чистое: %v\nсценарии не выполнялись; цели make check-* пересоздают окружение сами, для make check-running нужен make down && make up\n", err)
			return 1
		}
		e.clean = true
	}

	res := scenario.Run(ctx, Scenarios(e), scenario.Options{
		Only: o.Only, Stage: e.Stage, OnlyIgnoresStage: true, NameWidth: nameWidth, Out: e.Out,
		Skip: func(s scenario.Scenario) (bool, string) { r := skipReason(s, o); return r != "", r },
	})
	if res.Failed > 0 {
		return 1
	}
	return 0
}

// skipReason называет недостающие флаги сценария; пустая строка значит, что
// он выполняется.
func skipReason(s scenario.Scenario, o Options) string {
	if len(o.Only) > 0 {
		return ""
	}
	var flags []string
	if s.Optional && !o.Optional {
		flags = append(flags, "-optional")
	}
	if s.Compose && !o.Compose {
		flags = append(flags, "-compose")
	}
	if s.Chaos && !o.Chaos {
		flags = append(flags, "-chaos")
	}
	switch len(flags) {
	case 0:
		return ""
	case 1:
		return "нужен флаг " + flags[0]
	}
	return "нужны флаги " + strings.Join(flags, " и ")
}

// catalogKeys в порядке колонок ответа.
var catalogKeys = dataset.KeyNames()

var seq = dataset.Seq

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// eventTime даёт occurred_at события с точностью до секунды: так его пишет
// издатель. shift разводит времена двух событий одного сценария.
func eventTime(shift time.Duration) string {
	return time.Now().Add(shift).UTC().Truncate(time.Second).Format(time.RFC3339)
}
