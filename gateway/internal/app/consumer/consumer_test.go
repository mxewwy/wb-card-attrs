package consumer

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand"
	randv2 "math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/card-attrs/gateway/internal/adapters/out/coregrpc"
	"example.com/card-attrs/gateway/internal/adapters/out/metrics"
	"example.com/card-attrs/gateway/internal/app/bootstrap"
	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/coretest"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

const topic = "card-events"

type harness struct {
	t      *testing.T
	src    *coretest.Broker // и топик, и DLQ
	core   *coregrpc.Client
	m      *metrics.Registry
	state  *health.State
	logs   *coretest.Logs
	ready  atomic.Bool
	cons   *Consumer
	cancel context.CancelFunc
	done   chan error
}

// newHarness собирает консьюмер на датасете проверки: 1000 карточек из
// бутстрапа, три партиции, offset с нуля.
func newHarness(t *testing.T, specsFirst string) *harness {
	t.Helper()
	norm := normalize.New([]string{specsFirst})
	h := &harness{t: t, src: coretest.NewBroker(topic), state: health.New(true), logs: &coretest.Logs{}}
	h.core = coretest.Start(t, t.TempDir()).Client
	if _, err := h.core.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	quiet := ports.WithLogger(t.Context(), slog.New(slog.DiscardHandler))
	if _, err := h.core.Bootstrap(t.Context(), func(send func(*catalog.Row) error) error {
		_, err := bootstrap.Read(quiet, bytes.NewReader(dataset.Bootstrap()), norm, send)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	h.m = metrics.New(topic, h.core.Stats)
	cfg := Config{Topic: topic, MaxAttempts: 5, RetryBase: time.Millisecond}
	h.cons = New(h.src, h.src, h.core, norm, cfg, h.m, h.state, func() { h.state.SetReady(); h.ready.Store(true) })
	h.cons.downAfter = 20 * time.Millisecond
	return h
}

func (h *harness) send(e dataset.Event) (int, int64) {
	return h.src.Send(strconv.FormatInt(e.Article, 10), e.JSON())
}

// stats читает метрики датасета из ядра.
func (h *harness) stats() ports.Stats {
	h.t.Helper()
	st, err := h.core.Stats(h.t.Context())
	if err != nil {
		h.t.Fatal(err)
	}
	return st
}

func (h *harness) rows() int { return int(h.stats().DatasetRows) }

func (h *harness) swaps() int64 { return int64(h.stats().ViewSwapsTotal) }

func (h *harness) start() {
	ctx, cancel := context.WithCancel(h.logs.Ctx(context.Background()))
	h.cancel = cancel
	h.done = make(chan error, 1)
	go func() { h.done <- h.cons.Run(ctx) }()
	h.t.Cleanup(h.stop)
}

func (h *harness) stop() {
	if h.cancel == nil {
		return
	}
	h.cancel()
	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		h.t.Error("консьюмер не остановился по отмене контекста")
	}
	h.cancel = nil
}

func (h *harness) waitFor(what string, cond func() bool) {
	h.t.Helper()
	h.logs.WaitFor(h.t, what, cond)
}

func (h *harness) metric(name string, labels ...string) float64 {
	v, _ := h.m.Value(name, labels...)
	return v
}

func (h *harness) result(name string) float64 {
	return h.metric("consumer_events_total", "topic", topic, "result", name)
}

func (h *harness) waitResults(applied, duplicate, stale, errs float64) {
	h.t.Helper()
	got := func() []float64 {
		return []float64{h.result("applied"), h.result("duplicate"), h.result("stale"), h.result("error")}
	}
	want := []float64{applied, duplicate, stale, errs}
	h.waitFor(fmt.Sprintf("исходы %v", want), func() bool { return sum(got()) >= sum(want) })
	if !slices.Equal(got(), want) {
		h.t.Fatalf("исходы applied, duplicate, stale, error %v, ожидалось %v", got(), want)
	}
	// Исход посчитан до публикации представления: дождаться, пока позиция консьюмера догонит топик.
	h.waitFor("публикация представления", func() bool { return maps.Equal(h.stats().Offsets, h.src.Ends()) })
}

func sum(v []float64) (s float64) {
	for _, x := range v {
		s += x
	}
	return s
}

func (h *harness) row(article int64) (catalog.Row, bool) {
	st, err := h.core.State(h.t.Context(), article)
	if err != nil || !st.Found {
		return catalog.Row{}, false
	}
	return catalog.Row{Article: article, Version: st.Version, UpdatedAt: st.UpdatedAt.UnixNano(), Cells: st.Cells}, true
}

// envelopes раскодирует конверты DLQ.
func (h *harness) envelopes() []map[string]any {
	h.t.Helper()
	var out []map[string]any
	for _, m := range h.src.Letters() {
		var env map[string]any
		if err := json.Unmarshal(m.Value, &env); err != nil {
			h.t.Fatalf("конверт не JSON: %s", m.Value)
		}
		out = append(out, env)
	}
	return out
}

func (h *harness) dlqCount(reason string) float64 {
	return h.metric("consumer_dlq_total", "topic", topic, "reason", reason)
}

func (h *harness) retries() float64 { return h.metric("consumer_retries_total", "topic", topic) }

// recordSleeps подменяет паузы записью и возвращает снимок записанного.
func (h *harness) recordSleeps() func() []time.Duration {
	var mu sync.Mutex
	var pauses []time.Duration
	h.cons.sleep = func(_ context.Context, d time.Duration) {
		mu.Lock()
		pauses = append(pauses, d)
		mu.Unlock()
	}
	return func() []time.Duration {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(pauses)
	}
}

func ms(v ...time.Duration) []time.Duration {
	for i := range v {
		v[i] *= time.Millisecond
	}
	return v
}

func at(sec int) string {
	return time.Date(2026, 1, 15, 10, 41, sec, 0, time.UTC).Format(time.RFC3339)
}

func atNanos(sec int) int64 { return time.Date(2026, 1, 15, 10, 41, sec, 0, time.UTC).UnixNano() }

// Сценарий 13 контракта: применение событий, новый артикул, только посторонние характеристики.
func TestEventApplied(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.start()
	h.waitFor("готовность на пустом топике", h.ready.Load)
	swaps := h.swaps()

	h.send(dataset.New(30000301, 2, at(8),
		dataset.S(dataset.Items, "9 шт", dataset.Cert, "RU-D-TEST-13"),
		[]dataset.SpecGroup{{Title: "Основное", Specs: dataset.S(dataset.Country, "Турция")}, {Title: "Размеры и масса", Specs: dataset.S(dataset.Weight, "7.5 кг")}}))
	h.send(dataset.New(30000302, 2, at(9), dataset.S("Цвет", "белый"), dataset.G("Комплектация", "пакет")))
	h.send(dataset.Regular(31000001, 7, at(10), ""))
	h.waitResults(3, 0, 0, 0)

	row, ok := h.row(30000301)
	want := []catalog.Cell{{Status: catalog.Present, Str: "Турция"}, {Status: catalog.Present, Int: 9}, {Status: catalog.Present, Float: 7.5}, {Status: catalog.Present, Str: "RU-D-TEST-13"}}
	if !ok || row.Version != 2 || row.UpdatedAt != atNanos(8) {
		t.Fatalf("30000301: %+v", row)
	}
	for i := range want {
		if row.Cells[i] != want[i] {
			t.Errorf("30000301, колонка %d: %+v", i, row.Cells[i])
		}
	}
	row, _ = h.row(30000302)
	for i, c := range row.Cells {
		if c.Status != catalog.Absent {
			t.Errorf("30000302, колонка %d: характеристика, которой нет в событии, должна стать ABSENT: %+v", i, c)
		}
	}
	if row, ok = h.row(31000001); !ok || row.Version != 7 {
		t.Errorf("новый артикул применяется при любой версии: %+v, %v", row, ok)
	}
	if h.rows() != 1001 {
		t.Errorf("строк %d, ожидалась 1001", h.rows())
	}
	if h.swaps() <= swaps {
		t.Error("применение должно публиковать представление")
	}
	for _, k := range catalog.Keys() {
		sum := 0.0
		for _, s := range []string{"present", "absent", "unparsed"} {
			sum += h.metric("normalize_cells_total", "key", k.Name, "status", s)
		}
		if sum != 3 {
			t.Errorf("normalize_cells_total по ключу %s: %v, ожидалось 3", k.Name, sum)
		}
	}
	for _, field := range []string{`"event":"card_event"`, `"article":30000301`, `"result":"applied"`, `"event_id":`, `"partition":`, `"offset":`, `"version":2`} {
		if !strings.Contains(h.logs.String(), field) {
			t.Errorf("в логе card_event нет %s", field)
		}
	}
}

// Сценарии 14 и 15 контракта: дубликат по версии и устаревшее событие.
func TestDuplicateAndStale(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.start()

	first := dataset.Regular(30000311, 2, at(1), "4 кг")
	h.send(first)
	h.send(first) // то же сообщение байт в байт
	other := dataset.Regular(30000311, 2, at(2), "9 кг")
	other.EventID = "11111111-1111-4111-8111-111111111111"
	h.send(other) // та же версия, другой event_id и другие характеристики
	h.waitResults(1, 2, 0, 0)
	if row, _ := h.row(30000311); row.Version != 2 || row.Cells[2].Float != 4 || row.UpdatedAt != atNanos(1) {
		t.Errorf("30000311 после дубликатов: %+v", row)
	}

	h.send(dataset.Regular(30000321, 5, at(3), "5 кг"))
	h.waitResults(2, 2, 0, 0)
	h.send(dataset.Regular(30000321, 3, at(4), "3 кг"))
	h.send(dataset.Regular(30000321, 4, at(5), "4 кг"))
	// Подряд без ожидания: оба события могут попасть в один микробатч.
	h.send(dataset.Regular(30000322, 3, at(6), "3 кг"))
	h.send(dataset.Regular(30000322, 2, at(7), "2 кг"))
	h.waitResults(3, 2, 3, 0)
	if got := h.metric("event_freshness_seconds_count"); got != 3 {
		t.Errorf("freshness count %v, want 3 applied events", got)
	}
	if row, _ := h.row(30000321); row.Version != 5 || row.Cells[2].Float != 5 {
		t.Errorf("30000321: %+v", row)
	}
	if row, _ := h.row(30000322); row.Version != 3 || row.Cells[2].Float != 3 {
		t.Errorf("30000322: %+v", row)
	}
	if h.rows() != 1000 {
		t.Errorf("строк %d", h.rows())
	}
}

// Сценарий 16 контракта: отравленные сообщения уходят в DLQ, обработка продолжается.
func TestPoisonToDLQ(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.start()

	truncated := []byte(`{"event_id": "x"`)
	badArticle := []byte(`{"event_id":"e","schema_version":1,"article":"abc","version":2,"occurred_at":"2026-01-15T10:41:08Z"}`)
	p1, o1 := h.src.Send("30000331", truncated)
	p2, o2 := h.src.Send("30000331", badArticle)
	h.send(dataset.Regular(30000331, 2, at(1), ""))
	h.waitResults(1, 0, 0, 2)

	envs := h.envelopes()
	if len(envs) != 2 {
		t.Fatalf("конвертов в DLQ %d, ожидалось 2", len(envs))
	}
	wants := []struct {
		reason    string
		partition int
		offset    int64
		payload   []byte
	}{{"invalid_json", p1, o1, truncated}, {"schema_violation", p2, o2, badArticle}}
	for i, w := range wants {
		env := envs[i]
		payload, err := base64.StdEncoding.DecodeString(env["payload"].(string))
		if err != nil || !bytes.Equal(payload, w.payload) {
			t.Errorf("конверт %d: payload после base64 %q", i, payload)
		}
		if env["reason"] != w.reason || env["topic"] != topic || env["partition"] != float64(w.partition) || env["offset"] != float64(w.offset) || env["key"] != "30000331" {
			t.Errorf("конверт %d: %v", i, env)
		}
		if _, err := time.Parse(time.RFC3339, env["failed_at"].(string)); err != nil {
			t.Errorf("конверт %d: failed_at %v", i, env["failed_at"])
		}
	}
	if h.dlqCount("invalid_json") != 1 || h.dlqCount("schema_violation") != 1 || h.dlqCount("unknown_schema_version") != 0 {
		t.Errorf("consumer_dlq_total: %v/%v", h.dlqCount("invalid_json"), h.dlqCount("schema_violation"))
	}
	if h.retries() != 0 {
		t.Errorf("ошибки разбора постоянные и не повторяются, повторов %v", h.retries())
	}
	if row, _ := h.row(30000331); row.Version != 2 {
		t.Errorf("событие после отравленных не применено: %+v", row)
	}
	if got := strings.Count(h.logs.String(), `"event":"dlq"`); got != 2 {
		t.Errorf("записей dlq в логе %d", got)
	}
	if !strings.Contains(h.logs.String(), fmt.Sprintf(`"event":"dlq","topic":"card-events","partition":%d,"offset":%d,"reason":"invalid_json"`, p1, o1)) {
		t.Errorf("в записи dlq нет partition и offset отравленного сообщения:\n%s", h.logs.String())
	}
}

// Сценарий 17 контракта: версии схемы, удаление и возврат артикула.
func TestSchemaVersionsAndDeletion(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.start()
	yes, no := true, false

	h.send(dataset.Regular(30000341, 2, at(1), ""))
	v2 := dataset.Regular(30000341, 3, at(2), "")
	v2.SchemaVersion, v2.Deleted = 2, &no
	h.send(v2)

	del := dataset.New(30000342, 2, at(3), nil, nil)
	del.SchemaVersion, del.Deleted = 2, &yes
	h.send(del)
	h.waitResults(3, 0, 0, 0)
	if _, ok := h.row(30000342); ok {
		t.Fatal("артикул не удалён событием deleted: true")
	}
	if h.rows() != 999 {
		t.Errorf("строк %d после удаления, ожидалось 999", h.rows())
	}

	h.send(dataset.Regular(30000342, 1, at(4), "")) // версия не выше сохранённой: не воскрешает
	h.waitResults(3, 0, 1, 0)
	if _, ok := h.row(30000342); ok {
		t.Fatal("устаревшее событие воскресило удалённый артикул")
	}
	h.send(dataset.Regular(30000342, 3, at(5), ""))
	h.waitResults(4, 0, 1, 0)
	if row, ok := h.row(30000342); !ok || row.Version != 3 || h.rows() != 1000 {
		t.Fatalf("артикул не вернулся: %+v, %v", row, ok)
	}

	ignored := dataset.Regular(30000343, 2, at(6), "")
	ignored.Deleted = &yes // schema_version 1: поле deleted игнорируется
	h.send(ignored)
	unknown := dataset.Regular(30000341, 4, at(7), "")
	unknown.SchemaVersion = 3
	h.send(unknown)
	h.waitResults(5, 0, 1, 1)
	if row, ok := h.row(30000343); !ok || row.Version != 2 {
		t.Errorf("30000343: %+v, %v", row, ok)
	}
	if row, _ := h.row(30000341); row.Version != 3 {
		t.Errorf("30000341: версия %d, ожидалась 3", row.Version)
	}
	envs := h.envelopes()
	if len(envs) != 1 || envs[0]["reason"] != "unknown_schema_version" || h.dlqCount("unknown_schema_version") != 1 {
		t.Errorf("DLQ: %v", envs)
	}
}

// Сценарии 18 и 23 контракта: чтение начинается с offset из манифеста.
func TestStartsFromSnapshotOffsets(t *testing.T) {
	h := newHarness(t, "weight_kg")
	// До старта сервиса в топике уже лежат сообщения; снапшот учёл первые два в партиции артикула.
	p, _ := h.send(dataset.Regular(30000351, 2, at(1), "9.5 кг"))
	h.send(dataset.Regular(30000351, 3, at(2), "1 кг"))
	h.send(dataset.Regular(30000351, 4, at(3), "3.5 кг"))
	h.send(dataset.Regular(30000351, 4, at(4), "7 кг"))
	h.cons.cfg.Start = map[int]int64{p: 2}

	if h.ready.Load() {
		t.Fatal("готовность до догона дельт")
	}
	h.start()
	h.waitFor("готовность после догона", h.ready.Load)
	// К моменту готовности конечные offset на момент старта уже применены и опубликованы.
	if row, _ := h.row(30000351); row.Version != 4 || row.Cells[2].Float != 3.5 {
		t.Errorf("30000351 в момент готовности: %+v", row)
	}
	h.waitResults(1, 1, 0, 0)
	off := h.stats().Offsets
	if len(off) != 3 || off[p] != 4 {
		t.Errorf("offsets после догона: %v", off)
	}
	for q := range 3 {
		if lag, ok := h.m.Value("consumer_lag", "topic", topic, "partition", strconv.Itoa(q)); !ok || lag != 0 {
			t.Errorf("consumer_lag партиции %d: %v, %v", q, lag, ok)
		}
	}
	if _, r := h.state.Report(time.Now()); r.Consumer.Lag == nil || *r.Consumer.Lag != 0 {
		t.Errorf("отставание в health: %+v", r.Consumer)
	}
}

func TestMicrobatchPublishesOnce(t *testing.T) {
	h := newHarness(t, "weight_kg")
	// 60 версий одного артикула лежат в топике до старта: они придут одним чтением.
	for v := int64(2); v <= 61; v++ {
		h.send(dataset.Linked(30000401, v, at(1)))
	}
	before := h.swaps()
	h.start()
	h.waitResults(60, 0, 0, 0)
	h.stop()

	if row, _ := h.row(30000401); row.Version != 61 || row.Cells[1].Int != 61 || row.Cells[3].Str != "V-61" {
		t.Errorf("обновления одного артикула должны слиться в последнюю версию: %+v", row)
	}
	// Две служебные публикации возможны: offset новых партиций и применение микробатча.
	if got := h.swaps() - before; got != 2 {
		t.Errorf("публикаций %d: микробатч из 60 событий публикуется один раз", got)
	}
	if int(h.stats().OverlayRows) != 1 {
		t.Errorf("строк в overlay %d", int(h.stats().OverlayRows))
	}
	if !strings.Contains(h.logs.String(), `"result":"applied"`) {
		t.Error("нет записей card_event")
	}
}

func TestTransientFetchErrorsAreRetried(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.src.Fail(2, 0, 0)
	h.start()
	h.waitFor("готовность", h.ready.Load)
	if h.retries() != 2 {
		t.Errorf("повторов %v, ожидалось 2", h.retries())
	}

	// Брокер пропал: чтение не удаётся дольше DownAfter, health показывает kafka: down.
	h.src.Fail(0, 1<<30, 0)
	h.waitFor("kafka: down", func() bool {
		_, r := h.state.Report(time.Now())
		return r.Kafka == "down" && r.Status == health.StatusDegraded
	})
	if h.retries() <= 2 {
		t.Error("повторы чтения не посчитаны")
	}
	for _, field := range []string{`"event":"retry"`, `"op":"fetch"`, `"topic":"card-events"`, `"attempt":`, `"err":"connection reset by peer"`, `"partition":`, `"offset":`} {
		if !strings.Contains(h.logs.String(), field) {
			t.Errorf("в записи retry нет %s", field)
		}
	}
	// Повторы при старте (список партиций) уже восстановились: одна запись recovered на цикл повторов.
	if got := strings.Count(h.logs.String(), `"event":"recovered"`); got != 1 {
		t.Errorf("записей recovered %d, ожидалась 1 (список партиций после 2 повторов):\n%s", got, h.logs.String())
	}
	if !strings.Contains(h.logs.String(), `"event":"recovered","op":"partitions","topic":"card-events","partition":-1,"offset":-1,"attempts":2`) {
		t.Errorf("запись recovered без op, attempts или с другим числом попыток:\n%s", h.logs.String())
	}

	// Брокер вернулся: консьюмер восстанавливается сам и применяет накопленное.
	h.send(dataset.Regular(30000461, 2, at(1), ""))
	h.src.Fail(0, 0, 0)
	h.waitResults(1, 0, 0, 0)
	h.waitFor("kafka: up", func() bool {
		_, r := h.state.Report(time.Now())
		return r.Kafka == "up" && r.Status != health.StatusDegraded
	})
	if h.dlqCount("invalid_json")+h.dlqCount("schema_violation")+h.dlqCount("unknown_schema_version") != 0 {
		t.Error("транзиентная ошибка не должна отправлять сообщения в DLQ")
	}
	// Восстановление чтения: по одной записи recovered на партицию, уровень info, поле op.
	h.waitFor("записи recovered по трём партициям", func() bool {
		return strings.Count(h.logs.String(), `"event":"recovered","op":"fetch"`) == 3
	})
	if strings.Count(h.logs.String(), `"level":"info","msg":"broker operation recovered after retries"`) != 4 {
		t.Errorf("записи recovered должны быть уровня info, одна на восстановление:\n%s", h.logs.String())
	}
}

func TestDLQPublishIsRetriedUntilConfirmed(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.src.Fail(0, 0, 7) // больше MaxAttempts: цикл пауз начинается заново, сообщение не теряется
	h.start()
	h.src.Send("30000331", []byte(`not json`))
	h.send(dataset.Regular(30000331, 2, at(1), ""))
	h.waitResults(1, 0, 0, 1)
	if len(h.envelopes()) != 1 || h.dlqCount("invalid_json") != 1 {
		t.Errorf("конвертов %d, счётчик %v", len(h.envelopes()), h.dlqCount("invalid_json"))
	}
	if h.retries() != 7 {
		t.Errorf("повторов публикации %v, ожидалось 7", h.retries())
	}
	if !strings.Contains(h.logs.String(), `"event":"retry","op":"dlq_publish"`) {
		t.Errorf("запись retry публикации в DLQ без op:\n%s", h.logs.String())
	}
	if got := strings.Count(h.logs.String(), `"event":"recovered"`); got != 1 || !strings.Contains(h.logs.String(), `"event":"recovered","op":"dlq_publish","topic":"card-events","partition":`) ||
		!strings.Contains(h.logs.String(), `"attempts":7`) {
		t.Errorf("ожидалась одна запись recovered с op dlq_publish и attempts 7, найдено %d:\n%s", got, h.logs.String())
	}
}

func TestRetryBackoffDoublesWithinCycle(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.cons.cfg.RetryBase = 200 * time.Millisecond
	pauses := h.recordSleeps()
	h.cons.randN = func(int64) int64 { return 0 } // наименьшая добавка: пауза равна половине верхней границы
	calls := 0
	err := h.cons.retry(h.logs.Ctx(t.Context()), opFetch, 0, 0, func(context.Context) error {
		if calls++; calls <= 7 {
			return errors.New("fail")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := ms(100, 200, 400, 800, 1600, 100, 200); !slices.Equal(pauses(), want) {
		t.Errorf("паузы %v, ожидалось %v", pauses(), want)
	}

	ctx, cancel := context.WithCancel(h.logs.Ctx(t.Context()))
	cancel()
	if err := h.cons.retry(ctx, opFetch, 0, 0, func(context.Context) error { return errors.New("fail") }); !errors.Is(err, context.Canceled) {
		t.Errorf("отмена контекста должна прерывать повторы: %v", err)
	}
}

// Equal jitter: пауза попытки лежит в [d/2, d], где d это RetryBase с
// удвоением внутри цикла из MaxAttempts попыток.
func TestRetryBackoffJitterBounds(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.cons.cfg.RetryBase = 200 * time.Millisecond
	h.cons.cfg.MaxAttempts = 5
	upper := []time.Duration{200, 400, 800, 1600, 3200, 200, 400}

	var asked []int64
	h.cons.randN = func(n int64) int64 { asked = append(asked, n); return 0 }
	for i, u := range upper {
		d := u * time.Millisecond
		if got := h.cons.backoff(i + 1); got != d/2 {
			t.Errorf("попытка %d, наименьшая добавка: пауза %v, ожидалось %v", i+1, got, d/2)
		}
		if asked[i] != int64(d/2)+1 {
			t.Errorf("попытка %d: добавка запрошена из [0, %d), ожидалось [0, %d)", i+1, asked[i], int64(d/2)+1)
		}
	}
	h.cons.randN = func(n int64) int64 { return n - 1 }
	for i, u := range upper {
		if got := h.cons.backoff(i + 1); got != u*time.Millisecond {
			t.Errorf("попытка %d, наибольшая добавка: пауза %v, ожидалось %v", i+1, got, u*time.Millisecond)
		}
	}

	// Настоящий источник случайности с фиксированным зерном: каждая пауза в
	// границах, паузы различаются.
	h.cons.randN = randv2.New(randv2.NewPCG(1, 2)).Int64N
	seen := map[time.Duration]bool{}
	for i := range 1000 {
		attempt := i%len(upper) + 1
		d := upper[attempt-1] * time.Millisecond
		got := h.cons.backoff(attempt)
		if got < d/2 || got > d {
			t.Fatalf("попытка %d: пауза %v вне [%v, %v]", attempt, got, d/2, d)
		}
		seen[got] = true
	}
	if len(seen) < 100 {
		t.Errorf("различных пауз %d из 1000: добавка не случайна", len(seen))
	}
}

// Большие CONSUMER_MAX_ATTEMPTS и CONSUMER_RETRY_BASE: граница паузы
// удваивается без переполнения и упирается в maxRetryPause, пауза не нулевая
// и не паникует.
func TestRetryBackoffIsCapped(t *testing.T) {
	h := newHarness(t, "weight_kg")
	for _, c := range []struct {
		base     time.Duration
		attempts int
	}{{200 * time.Millisecond, 37}, {200 * time.Millisecond, 64}, {time.Millisecond, 1000}, {time.Hour, 5}, {time.Duration(1<<62 + 1), 100}} {
		h.cons.cfg.RetryBase, h.cons.cfg.MaxAttempts = c.base, c.attempts
		h.cons.randN = func(n int64) int64 { return n - 1 } // наибольшая добавка: пауза равна границе
		for _, attempt := range []int{1, 36, 37, 63, 64, 65, 100, 999, 1000, 1 << 20} {
			got := h.cons.backoff(attempt)
			if got <= 0 || got > maxRetryPause {
				t.Errorf("RetryBase %v, MaxAttempts %d, попытка %d: пауза %v вне (0, %v]", c.base, c.attempts, attempt, got, maxRetryPause)
			}
		}
		h.cons.randN = randv2.Int64N
		for attempt := 1; attempt <= 2*c.attempts; attempt++ {
			if got := h.cons.backoff(attempt); got <= 0 || got > maxRetryPause {
				t.Fatalf("RetryBase %v, MaxAttempts %d, попытка %d: пауза %v", c.base, c.attempts, attempt, got)
			}
		}
	}
	h.cons.cfg.RetryBase, h.cons.cfg.MaxAttempts = 200*time.Millisecond, 100
	h.cons.randN = func(n int64) int64 { return n - 1 }
	if got := h.cons.backoff(7); got != maxRetryPause {
		t.Errorf("200 мс с удвоением шесть раз это 12.8 с, пауза %v, ожидался потолок %v", got, maxRetryPause)
	}
	if got := h.cons.backoff(6); got != 6400*time.Millisecond {
		t.Errorf("ниже потолка граница удваивается: %v", got)
	}
}

// Сообщение около 900 КБ: конверт с телом в base64 длиннее предела брокера,
// поэтому тело обрезается, конверт помечен payload_truncated и публикуется с
// первой попытки.
func TestLargePoisonFitsDLQ(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.start()
	body := bytes.Repeat([]byte("{"), 900_000)
	h.src.Send("30000332", body)
	h.waitResults(0, 0, 0, 1)
	msg := h.src.Letters()[0]
	if size := len(msg.Key) + len(msg.Value); size > ports.MaxDeadLetterBytes {
		t.Errorf("ключ и конверт %d байт, предел %d", size, ports.MaxDeadLetterBytes)
	}
	env := h.envelopes()[0]
	payload, err := base64.StdEncoding.DecodeString(env["payload"].(string))
	if err != nil || len(payload) == 0 || !bytes.HasPrefix(body, payload) {
		t.Errorf("payload не начало тела: %d байт, %v", len(payload), err)
	}
	if env["payload_truncated"] != true || env["payload_bytes"] != float64(len(body)) || env["reason"] != "invalid_json" || env["key"] != "30000332" {
		t.Errorf("конверт: truncated %v, bytes %v, reason %v, key %v", env["payload_truncated"], env["payload_bytes"], env["reason"], env["key"])
	}
	if h.retries() != 0 {
		t.Errorf("публикация повторялась %v раз", h.retries())
	}
}

// Сценарий 24 контракта: перемешанная история с повторами сходится к модели.
func TestReplayHistoryMatchesModel(t *testing.T) {
	h := newHarness(t, "items_in_pack")
	h.src.Chunk = 37 // чтение рваными порциями, чтобы микробатчи были разного размера
	type pair struct{ article, version int64 }
	var msgs []pair
	for a := int64(30000501); a <= 30000540; a++ {
		for v := int64(2); v <= 16; v++ {
			msgs = append(msgs, pair{a, v})
		}
	}
	rng := rand.New(rand.NewSource(42))
	for range 400 {
		msgs = append(msgs, msgs[rng.Intn(600)])
	}
	rng.Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })

	model := map[int64]int64{}
	var applied, duplicate, stale float64
	for _, m := range msgs {
		known, ok := model[m.article]
		if !ok {
			known = 1
		}
		switch {
		case m.version > known:
			model[m.article] = m.version
			applied++
		case m.version == known:
			duplicate++
		default:
			stale++
		}
	}
	h.start()
	for _, m := range msgs {
		h.send(dataset.Linked(m.article, m.version, at(int(m.version))))
	}
	h.waitResults(applied, duplicate, stale, 0)
	for a := int64(30000501); a <= 30000540; a++ {
		row, _ := h.row(a)
		if row.Version != 16 || row.Cells[0].Str != dataset.Countries[16%5] || row.Cells[1].Int != 16 || row.Cells[2].Float != 16.5 || row.Cells[3].Str != "V-16" {
			t.Errorf("артикул %d: %+v", a, row)
		}
	}
	if h.rows() != 1000 {
		t.Errorf("строк %d", h.rows())
	}
}

func TestRunStopsWhilePartitionsUnavailable(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.src.Fail(1<<30, 0, 0)
	h.start()
	h.waitFor("повторы запроса партиций", func() bool { return h.retries() > 3 })
	if h.ready.Load() {
		t.Error("без брокера сервис не должен становиться готовым")
	}
	h.stop()
}

// Топик пересоздан, а снапшот остался: offset из манифеста больше конца партиции.
func TestStoredOffsetBeyondTopicEndResetsToBeginning(t *testing.T) {
	h := newHarness(t, "weight_kg")
	p, _ := h.send(dataset.Regular(30000351, 2, at(1), "9.5 кг"))
	h.cons.cfg.Start = map[int]int64{p: 700}
	h.start()
	h.waitFor("готовность после сброса offset", h.ready.Load)
	if h.result("applied") != 1 {
		t.Errorf("к моменту готовности партиция должна быть дочитана с начала: applied=%v", h.result("applied"))
	}
	h.waitFor("offset партиции после сброса", func() bool { return h.stats().Offsets[p] == 1 })
	if row, _ := h.row(30000351); row.Version != 2 {
		t.Errorf("30000351: %+v", row)
	}
	if !strings.Contains(h.logs.String(), `"event":"offset_reset"`) {
		t.Error("сброс offset должен быть виден в логе")
	}
	if h.retries() != 0 {
		t.Errorf("сброс offset это не повтор: %v", h.retries())
	}
}

// fakeCore отвечает на Apply заданными ошибками, затем передаёт вызов ядру.
type fakeCore struct {
	next ports.CoreApplier
	errs []error
	mu   sync.Mutex
}

func (f *fakeCore) Apply(ctx context.Context, rows []*catalog.Row, offsets map[int]int64) (ports.ApplyResult, error) {
	f.mu.Lock()
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		f.mu.Unlock()
		return ports.ApplyResult{}, err
	}
	f.mu.Unlock()
	return f.next.Apply(ctx, rows, offsets)
}

// Недоступное ядро: Apply повторяется до успеха раз в coreRetryPause, событие
// применяется один раз, запись core_unavailable пишется на каждую попытку.
func TestCoreUnavailableIsRetried(t *testing.T) {
	h := newHarness(t, "weight_kg")
	unavailable := status.Error(codes.Unavailable, "connection refused")
	errs := make([]error, 5)
	for i := range errs {
		errs[i] = &ports.CoreError{Err: unavailable}
	}
	h.cons.core = &fakeCore{next: h.core, errs: errs}
	pauses := h.recordSleeps()
	h.send(dataset.Regular(30000361, 2, at(1), "2 кг"))
	h.start()
	h.waitResults(1, 0, 0, 0)
	if row, ok := h.row(30000361); !ok || row.Version != 2 {
		t.Errorf("30000361: %+v", row)
	}
	if got := strings.Count(h.logs.String(), `"msg":"core apply failed, retrying","event":"core_unavailable"`); got != 5 {
		t.Errorf("записей core_unavailable %d на 5 отказов, ожидалась запись на каждый", got)
	}
	if got := pauses(); len(got) < 5 || slices.ContainsFunc(got[:5], func(d time.Duration) bool { return d != coreRetryPause }) {
		t.Errorf("паузы %v, ожидалось не меньше пяти по %v", got, coreRetryPause)
	}
}

// Ядро отвергает микробатч долго: пауза растёт так же, как у операций брокера,
// запись пишется на первую неудачу и каждую 20-ю.
func TestCoreRejectionBacksOff(t *testing.T) {
	h := newHarness(t, "weight_kg")
	errs := make([]error, 45)
	for i := range errs {
		errs[i] = &ports.CoreError{Err: status.Error(codes.InvalidArgument, "bad row"), Rejected: true}
	}
	h.cons.core = &fakeCore{next: h.core, errs: errs}
	h.cons.cfg.RetryBase = 200 * time.Millisecond
	h.cons.randN = func(int64) int64 { return 0 }
	pauses := h.recordSleeps()
	h.send(dataset.Regular(30000363, 2, at(1), "2 кг"))
	h.start()
	h.waitResults(1, 0, 0, 0)
	logs := h.logs.String()
	if got := strings.Count(logs, `"msg":"core rejected the microbatch, retrying","event":"core_unavailable"`); got != 3 {
		t.Errorf("записей об отвергнутом микробатче %d на 45 отказов, ожидалось 3: первая и каждая 20-я", got)
	}
	for _, a := range []string{`"attempt":1,`, `"attempt":21,`, `"attempt":41,`} {
		if !strings.Contains(logs, a) {
			t.Errorf("нет записи с %s:\n%s", a, logs)
		}
	}
	if got, want := pauses(), ms(100, 200, 400, 800, 1600, 100); len(got) < len(want) || !slices.Equal(got[:len(want)], want) {
		t.Errorf("паузы %v, ожидалось начало %v", got, want)
	}
}

// Ядро отвергло микробатч или ответило не по протоколу: повтор тот же, но
// запись говорит, что ядро отвергло микробатч, и несёт ошибку ядра.
func TestCoreRejectedMicrobatchIsLogged(t *testing.T) {
	h := newHarness(t, "weight_kg")
	rejected := &ports.CoreError{Err: status.Error(codes.InvalidArgument, "article 30000362 has 3 cells, catalog has 4 keys"), Rejected: true}
	h.cons.core = &fakeCore{next: h.core, errs: []error{rejected, ports.ProtocolError("Apply: results[0] = DECISION_UNSPECIFIED")}}
	h.cons.sleep = func(context.Context, time.Duration) {}
	h.send(dataset.Regular(30000362, 2, at(1), "2 кг"))
	h.start()
	h.waitResults(1, 0, 0, 0)
	logs := h.logs.String()
	if !strings.Contains(logs, `"msg":"core rejected the microbatch, retrying","event":"core_unavailable"`) ||
		!strings.Contains(logs, `"attempt":1,"err":"rpc error: code = InvalidArgument desc = article 30000362 has 3 cells`) {
		t.Errorf("запись об отвергнутом микробатче без ошибки ядра:\n%s", logs)
	}
	if strings.Count(logs, `"event":"core_unavailable"`) != 1 {
		t.Errorf("вторая неудача подряд не пишется:\n%s", logs)
	}
}

// Ядро перезапустилось без состояния: консьюмер останавливается с ErrCoreLost.
func TestCoreLostStopsConsumer(t *testing.T) {
	h := newHarness(t, "weight_kg")
	h.cons.core = &fakeCore{next: h.core, errs: []error{fmt.Errorf("%w: call Init", ports.ErrNotInitialized)}}
	h.start()
	select {
	case err := <-h.done:
		if !errors.Is(err, ErrCoreLost) {
			t.Errorf("Run вернул %v, ожидался ErrCoreLost", err)
		}
		h.cancel = nil
	case <-time.After(5 * time.Second):
		t.Fatal("консьюмер не остановился после потери состояния ядра")
	}
}
