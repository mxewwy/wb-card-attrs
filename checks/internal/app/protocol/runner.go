// Package protocol проверяет ядро по протоколу core.proto, файл на сценарий.
// Его вызывают команда checks/cmd/corecheck и тест двойника ядра. Сообщение о
// нарушении называет правило, ожидание и полученное значение.
package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/card-attrs/checks/internal/domain/coremodel"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/checks/internal/scenario"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Config задаёт прогон.
type Config struct {
	Client     corev1.CoreClient
	Partitions int // PARTITIONS ядра: число файлов в версии снапшота
	Keep       int // SNAPSHOT_KEEP ядра
	// Restart перезапускает ядро с тем же каталогом снапшотов и без состояния
	// в памяти; nil пропускает сценарии с рестартом.
	Restart func(ctx context.Context) error
	// Files читает и портит каталог снапшотов ядра; nil пропускает проверки файлов.
	Files ports.Snapshots
	// ConsistentFor ограничивает время сценария согласованного чтения; в Run
	// 0 означает 2 секунды.
	ConsistentFor time.Duration
}

// Suite держит состояние между сценариями одного прогона.
type Suite struct {
	cfg  Config
	c    corev1.CoreClient
	hash string
	m    *coremodel.Model
	note string // дополнение к строке PASS: измеренное значение

	lastVersion int64 // последняя записанная версия снапшота
	lastNowMs   int64 // now_unix_ms последней записи
}

// spec повторяет строку таблицы сценариев. Prereq: без сценария следующие не
// имеют смысла; Restart и Files: нужны Config.Restart и Config.Files.
type spec struct {
	scenario.Scenario
	run func(r *Suite, ctx context.Context) error
}

type sc = scenario.Scenario

// Этап 2 это каталог, бутстрап, чтение и снапшот без overlay; этап 3 это Apply,
// overlay, загрузка после рестарта и откат. Сценарии с Setup входят в оба
// прогона: они вызывают Init, LoadSnapshot и Bootstrap в том же порядке, что
// шлюз при старте (контракт, раздел 1.2).
var table = []spec{
	{sc{Num: 1, Name: "before_init", Stage: 2, Setup: true, Prereq: true}, (*Suite).beforeInit},
	{sc{Num: 2, Name: "init", Stage: 2, Setup: true, Prereq: true}, (*Suite).init},
	{sc{Num: 3, Name: "load_snapshot_empty", Stage: 2, Setup: true}, (*Suite).loadSnapshotEmpty},
	{sc{Num: 4, Name: "bootstrap", Stage: 2, Setup: true, Prereq: true}, (*Suite).bootstrap},
	{sc{Num: 5, Name: "stats_footprint", Stage: 2}, (*Suite).statsFootprint},
	{sc{Num: 6, Name: "lookup_encodings", Stage: 2}, (*Suite).lookupEncodings},
	{sc{Num: 7, Name: "lookup_all", Stage: 2}, (*Suite).lookupAll},
	{sc{Num: 8, Name: "state", Stage: 2}, (*Suite).state},
	{sc{Num: 9, Name: "apply_versions", Stage: 3, Prereq: true}, (*Suite).applyVersions},
	{sc{Num: 10, Name: "consistent_read", Stage: 3, Prereq: true}, (*Suite).consistentRead},
	{sc{Num: 11, Name: "write_snapshot", Stage: 2, Setup: true, Prereq: true}, (*Suite).writeSnapshot},
	{sc{Num: 12, Name: "snapshot_files", Stage: 2, Files: true}, (*Suite).snapshotFiles},
	{sc{Num: 13, Name: "restart_load", Stage: 3, Restart: true, Prereq: true, Timeout: 120 * time.Second}, (*Suite).restartLoad},
	{sc{Num: 14, Name: "snapshot_corrupted", Stage: 3, Restart: true, Files: true, Timeout: 120 * time.Second}, (*Suite).snapshotCorrupted},
}

// New готовит прогон.
func New(cfg Config) *Suite { return &Suite{cfg: cfg, c: cfg.Client} }

// Run выполняет сценарии по порядку и печатает отчёт в out: каждый опирается
// на состояние, оставленное предыдущими, поэтому после упавшего сценария с
// Prereq остальные пропускаются. only и stage выбирают сценарии, как флаги
// -only и -stage команды.
func Run(ctx context.Context, cfg Config, only []string, stage int, out io.Writer) scenario.Result {
	if cfg.ConsistentFor == 0 {
		cfg.ConsistentFor = 2 * time.Second
	}
	s := New(cfg)
	return scenario.Run(ctx, s.Scenarios(), scenario.Options{
		Only: only, Stage: stage, NameWidth: 22, Out: out, Skip: s.Skip, Note: s.Note,
	})
}

// Scenarios возвращает сценарии по порядку номеров.
func (s *Suite) Scenarios() []scenario.Scenario {
	out := make([]scenario.Scenario, len(table))
	for i, sp := range table {
		out[i] = sp.Scenario
		out[i].Run = func(ctx context.Context) error { return sp.run(s, ctx) }
	}
	return out
}

// Skip пропускает сценарии, которым нужен рестарт или каталог снапшотов,
// если их нет в Config.
func (s *Suite) Skip(sc scenario.Scenario) (bool, string) {
	switch {
	case sc.Restart && s.cfg.Restart == nil:
		return true, "нужен рестарт ядра; режим без рестартов"
	case sc.Files && s.cfg.Files == nil:
		return true, "нужен доступ к каталогу снапшотов"
	}
	return false, ""
}

// Note возвращает дополнение к строке PASS последнего прошедшего сценария и
// сбрасывает его.
func (s *Suite) Note() string {
	n := s.note
	s.note = ""
	return n
}

// Names возвращает номера, имена и этапы сценариев для справки команды.
func Names() []string {
	out := make([]string, len(table))
	for i, s := range table {
		stages := fmt.Sprint(s.Stage)
		if s.Setup {
			stages = "2, 3"
		}
		out[i] = fmt.Sprintf("%d %s (этап %s)", s.Num, s.Name, stages)
	}
	return out
}

const (
	ruleBeforeInit = "вызовы, кроме Init и Stats, до успешного Init отвечают FAILED_PRECONDITION (core.proto, шапка)"
	ruleHash       = "schema_hash по правилу протокола совпадает с хэшем шлюза (core.proto, Key)"
	ruleColumns    = "columns по одной на ключ запроса в порядке keys"
	ruleOneView    = "все ячейки ответа Lookup из одной версии каждого артикула (core.proto, шапка; контракт, раздел 2)"
)

type violation struct {
	rule string
	want any
	got  any
}

func (v violation) Error() string {
	return fmt.Sprintf("правило: %s; ожидалось: %v; получено: %v", v.rule, v.want, v.got)
}

func fail(rule string, want, got any) error { return violation{rule, want, got} }

// callErr оборачивает ошибку вызова, который должен был пройти.
func callErr(call string, err error) error {
	return fmt.Errorf("%s: вызов не прошёл: %w", call, err)
}

// wantCode проверяет код ошибки gRPC.
func wantCode(call, rule string, err error, code codes.Code) error {
	if got := status.Code(err); got != code {
		desc := "успешный ответ"
		if err != nil {
			desc = fmt.Sprintf("%s (%s)", got, status.Convert(err).Message())
		}
		return fail(call+": "+rule, code.String(), desc)
	}
	return nil
}

func join(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	if len(errs) > 5 {
		errs = append(errs[:5], fmt.Errorf("и ещё %d нарушений", len(errs)-5))
	}
	parts := make([]string, len(errs))
	for i, e := range errs {
		parts[i] = e.Error()
	}
	return errors.New(strings.Join(parts, "\n       "))
}
