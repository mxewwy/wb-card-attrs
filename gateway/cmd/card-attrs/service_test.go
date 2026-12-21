package main

// Тесты собранного шлюза: ядро это двойник gateway/internal/coretest, брокер
// в памяти.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"example.com/card-attrs/gateway/internal/config"
	"example.com/card-attrs/gateway/internal/coretest"
	"example.com/card-attrs/internal/dataset"
)

const manifestName = "manifest.json"

// manifest содержит только поля, которые проверяют тесты жизненного цикла.
type manifest struct {
	Version      int64            `json:"version"`
	KafkaOffsets map[string]int64 `json:"kafka_offsets"`
	Files        []struct {
		Name string `json:"name"`
		Rows int    `json:"rows"`
	} `json:"files"`
}

func (m manifest) Rows() int {
	total := 0
	for _, f := range m.Files {
		total += f.Rows
	}
	return total
}

const topic = "card-events"

func send(b *coretest.Broker, e dataset.Event) { b.Send(strconv.FormatInt(e.Article, 10), e.JSON()) }

// ends возвращает конечные offset топика в виде kafka_offsets манифеста.
func ends(b *coretest.Broker) map[string]int64 {
	out := map[string]int64{}
	for p, end := range b.Ends() {
		out[strconv.Itoa(p)] = end
	}
	return out
}

// Тесты, которые запускают сервис, идут в пузыре testing/synctest: паузы и
// интервалы идут по часам пузыря, поэтому ожидание недоступного ядра или
// брокера не тратит настоящее время и не зависит от загрузки машины. Файлы
// снапшотов пишутся на диск по-настоящему.

// instance запускает сервис поверх общего каталога снапшотов и брокера.
type instance struct {
	t      *testing.T
	app    *service
	logs   *coretest.Logs
	core   *coretest.Core
	cancel context.CancelFunc
	done   chan struct{}
	commit chan map[int]int64
}

type env struct {
	t       *testing.T
	cfg     config.Config
	b       *coretest.Broker
	snapDir string // каталог снапшотов ядра
	keep    int    // SNAPSHOT_KEEP ядра в тестах
}

func newEnv(t *testing.T) *env {
	t.Helper()
	dir := t.TempDir()
	file := filepath.Join(dir, "bootstrap.jsonl")
	if err := os.WriteFile(file, dataset.Bootstrap(), 0o644); err != nil {
		t.Fatal(err)
	}
	return &env{t: t, b: coretest.NewBroker(topic), snapDir: filepath.Join(dir, "snapshots"), keep: 3, cfg: config.Config{
		KafkaTopicUpdated: topic, KafkaGroup: "card-attrs", BootstrapFile: file,
		SnapshotInterval: 20 * time.Millisecond, BatchMax: 1000,
		ResolveSpecsFirst: []string{"weight_kg"}, ConsumerMaxAttempts: 5, ConsumerRetryBase: time.Millisecond, LogLevel: "info",
	}}
}

func (e *env) start(withKafka bool) *instance {
	e.t.Helper()
	in := &instance{t: e.t, logs: &coretest.Logs{}, done: make(chan struct{}), commit: make(chan map[int]int64, 1024)}
	// Ядро стартует вместе с шлюзом: рестарт instance это рестарт core и app.
	in.core = coretest.Start(e.t, e.snapDir)
	opts := options{Config: e.cfg, Core: in.core.Client}
	if withKafka {
		opts.Source, opts.DLQ = e.b, e.b
		opts.Commit = func(_ context.Context, offsets map[int]int64) error {
			select {
			case in.commit <- offsets:
			default:
			}
			return errors.New("group coordinator is not available") // ошибка коммита на работу не влияет
		}
	}
	in.app = assemble(opts)
	ctx, cancel := context.WithCancel(in.logs.Ctx(context.Background()))
	in.cancel = cancel
	go func() {
		in.app.app.Run(ctx)
		close(in.done)
	}()
	e.t.Cleanup(in.stop)
	return in
}

func (in *instance) stop() {
	in.cancel()
	select {
	case <-in.done:
	case <-time.After(5 * time.Second):
		in.t.Error("сервис не остановился за 5 секунд")
	}
	in.core.Stop()
}

func (in *instance) get(path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	in.app.handler.ServeHTTP(rec, httptest.NewRequestWithContext(in.logs.Ctx(context.Background()), http.MethodGet, path, nil))
	return rec
}

func (in *instance) waitFor(what string, cond func() bool) {
	in.t.Helper()
	in.logs.WaitFor(in.t, what, cond)
}

func (in *instance) waitReady() {
	in.t.Helper()
	in.waitFor("готовность", func() bool { return in.get("/health").Code == http.StatusOK })
}

func (in *instance) metric(name string, labels ...string) float64 {
	v, ok := in.app.Metrics.Value(name, labels...)
	if !ok {
		in.t.Errorf("серии %s%v нет", name, labels)
	}
	return v
}

func (in *instance) result(name string) float64 {
	return in.metric("consumer_events_total", "topic", topic, "result", name)
}

type state struct {
	Version   int64  `json:"version"`
	UpdatedAt string `json:"updated_at"`
	Source    string `json:"source"`
	Cells     map[string]struct {
		Status string `json:"status"`
		Value  any    `json:"value"`
	} `json:"cells"`
}

func (in *instance) state(article int64) (state, int) {
	rec := in.get(fmt.Sprintf("/v1/articles/%d/state", article))
	var st state
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		in.t.Fatalf("состояние %d: тело не JSON: %v: %s", article, err, rec.Body.String())
	}
	return st, rec.Code
}

func (in *instance) waitVersion(article, version int64) state {
	in.t.Helper()
	var st state
	in.waitFor(fmt.Sprintf("версия %d артикула %d", version, article), func() bool {
		st, _ = in.state(article)
		return st.Version == version
	})
	return st
}

func manifests(t *testing.T, dir string) []manifest {
	t.Helper()
	var out []manifest
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		body, err := os.ReadFile(filepath.Join(dir, e.Name(), manifestName))
		if err != nil {
			continue
		}
		var m manifest
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

func latest(ms []manifest) manifest {
	var best manifest
	for _, m := range ms {
		if m.Version > best.Version {
			best = m
		}
	}
	return best
}

func at(sec int) string {
	return time.Date(2026, 1, 15, 10, 41, sec, 0, time.UTC).Format(time.RFC3339)
}

// Сценарии 1 и 20 контракта: чистый старт из файла бутстрапа.
func TestCleanStartFromBootstrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		in := e.start(true)

		// До готовности /health отвечает 503 loading или уже 200; батч отвечает not_ready.
		rec := in.get("/health")
		if rec.Code != http.StatusServiceUnavailable && rec.Code != http.StatusOK {
			t.Errorf("health при старте: %d", rec.Code)
		}
		in.waitReady()

		rec = in.get("/health")
		if !strings.Contains(rec.Body.String(), `"status":"ok"`) || !strings.Contains(rec.Body.String(), `"kafka":"up"`) || !strings.Contains(rec.Body.String(), `"lag":0`) {
			t.Errorf("health после готовности: %s", rec.Body.String())
		}
		if in.metric("snapshot_load_total", "result", "missing") != 1 || in.metric("snapshot_load_total", "result", "ok") != 0 ||
			in.metric("snapshot_load_total", "result", "crc_mismatch") != 0 || in.metric("snapshot_load_total", "result", "schema_mismatch") != 0 {
			t.Error("на чистом окружении snapshot_load_total{missing} равен 1, остальные 0")
		}
		if in.metric("dataset_rows") != 1000 {
			t.Errorf("dataset_rows %v", in.metric("dataset_rows"))
		}
		for _, k := range []string{"country", "items_in_pack", "weight_kg", "certificate_code"} {
			sum := 0.0
			for _, s := range []string{"present", "absent", "unparsed"} {
				sum += in.metric("normalize_cells_total", "key", k, "status", s)
			}
			if sum != 1000 {
				t.Errorf("normalize_cells_total по ключу %s: %v", k, sum)
			}
		}
		for _, col := range []string{"index", "version", "status", "country", "items_in_pack", "weight_kg", "certificate_code"} {
			if in.metric("dataset_bytes", "column", col) <= 0 {
				t.Errorf("dataset_bytes{column=%q} не больше нуля", col)
			}
		}
		if per := in.metric("dataset_bytes_per_row"); per <= 0 || per > 64 {
			t.Errorf("dataset_bytes_per_row %v", per)
		} else {
			t.Logf("dataset_bytes_per_row %.1f", per)
		}
		if st, code := in.state(30000301); code != http.StatusOK || st.Version != 1 || st.Source != "base" || st.UpdatedAt != "2026-01-01T00:00:00Z" {
			t.Errorf("30000301 после бутстрапа: %d %+v", code, st)
		}

		// Первая версия снапшота пишется не позже одного интервала после готовности.
		in.waitFor("первый снапшот", func() bool { return in.metric("snapshot_version") >= 1 })
		if !strings.Contains(in.get("/health").Body.String(), `"snapshot":{"version":`) || strings.Contains(in.get("/health").Body.String(), `"age_seconds":null`) {
			t.Errorf("health после снапшота: %s", in.get("/health").Body.String())
		}
		if in.metric("snapshot_duration_seconds_count") < 1 {
			t.Error("snapshot_duration_seconds не наблюдается")
		}
		select {
		case off := <-in.commit:
			if len(off) != 3 {
				t.Errorf("в группу коммитятся offset всех партиций: %v", off)
			}
		case <-time.After(5 * time.Second):
			t.Error("offset снапшота не закоммичен в группу")
		}
		for _, ev := range []string{`"event":"snapshot_loaded","version":0,"result":"missing"`, `"event":"snapshot_written","version":1,"rows":1000,"files":16`, `"event":"view_swap"`, `"kafka_offsets":{"0":0,"1":0,"2":0}`} {
			if !strings.Contains(in.logs.String(), ev) {
				t.Errorf("в логе нет %s", ev)
			}
		}
	})
}

// Сценарий 18 контракта: рестарт со снапшота и догон только хвоста топика.
func TestRestartFromSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		in := e.start(true)
		in.waitReady()

		for _, a := range []int64{30000351, 30000352, 30000353} {
			send(e.b, dataset.Regular(a, 2, at(1), "9.5 кг"))
		}
		for _, a := range []int64{30000351, 30000352, 30000353} {
			in.waitVersion(a, 2)
		}
		// Спокойное состояние: overlay перенесён в базу, манифест догнал топик, версий не меньше SNAPSHOT_KEEP.
		in.waitFor("спокойное состояние", func() bool {
			ms := manifests(t, e.snapDir)
			return in.metric("overlay_rows") == 0 && len(ms) == e.keep && fmt.Sprint(latest(ms).KafkaOffsets) == fmt.Sprint(ends(e.b))
		})
		if st, _ := in.state(30000353); st.Source != "base" {
			t.Errorf("в спокойном состоянии строка читается из базы: %+v", st)
		}
		if age := in.metric("snapshot_age_seconds"); age > 10 {
			t.Errorf("snapshot_age_seconds %v", age)
		}
		in.stop()

		ms := manifests(t, e.snapDir)
		last := latest(ms)
		if len(ms) != e.keep {
			t.Fatalf("версий с манифестом %d, ожидалось %d", len(ms), e.keep)
		}
		if len(last.Files) != 16 || last.Rows() != 1000 || fmt.Sprint(last.KafkaOffsets) != fmt.Sprint(ends(e.b)) {
			t.Fatalf("последний манифест: файлов %d, строк %d, offsets %v", len(last.Files), last.Rows(), last.KafkaOffsets)
		}

		// Пока сервис остановлен, в топик приходят четыре сообщения.
		send(e.b, dataset.Regular(30000351, 3, at(2), "3.5 кг"))
		send(e.b, dataset.Regular(30000354, 2, at(3), ""))
		send(e.b, dataset.Regular(30000355, 2, at(4), ""))
		send(e.b, dataset.Regular(30000352, 2, at(5), "1 кг"))

		in = e.start(true)
		in.waitReady()
		// Сразу после готовности, без ожидания: дельты уже догнаны.
		if st, _ := in.state(30000351); st.Version != 3 || st.Cells["weight_kg"].Value != 3.5 {
			t.Errorf("30000351: %+v", st)
		}
		for _, a := range []int64{30000354, 30000355, 30000352} {
			if st, _ := in.state(a); st.Version != 2 {
				t.Errorf("%d: версия %d", a, st.Version)
			}
		}
		if st, _ := in.state(30000353); st.Version != 2 || st.Cells["weight_kg"].Value != 9.5 || st.Source != "base" || st.UpdatedAt != at(1) {
			t.Errorf("30000353: %+v", st)
		}
		if st, _ := in.state(30000352); st.Cells["weight_kg"].Value != 9.5 {
			t.Errorf("повтор версии 2 не должен менять данные: %+v", st)
		}
		if st, _ := in.state(30000009); st.Cells["weight_kg"].Value != 1.5 || st.Cells["items_in_pack"].Value != 4.0 || st.Cells["country"].Value != "Китай" {
			t.Errorf("особый артикул 30000009 после рестарта: %+v", st)
		}
		if in.metric("dataset_rows") != 1000 {
			t.Errorf("dataset_rows %v", in.metric("dataset_rows"))
		}
		if in.metric("snapshot_load_total", "result", "ok") != 1 || in.metric("snapshot_load_total", "result", "missing") != 0 || in.metric("snapshot_load_total", "result", "crc_mismatch") != 0 {
			t.Error("после рестарта snapshot_load_total{ok} равен 1, остальные 0")
		}
		if in.result("applied") != 3 || in.result("duplicate") != 1 || in.result("stale") != 0 || in.result("error") != 0 {
			t.Errorf("после рестарта прочитаны только сообщения после offset манифеста: applied=%v duplicate=%v stale=%v error=%v",
				in.result("applied"), in.result("duplicate"), in.result("stale"), in.result("error"))
		}
		if !strings.Contains(in.logs.String(), fmt.Sprintf(`"event":"snapshot_loaded","version":%d,"result":"ok"`, last.Version)) {
			t.Errorf("в логе нет snapshot_loaded с версией %d", last.Version)
		}
		if in.metric("snapshot_version") < float64(last.Version) {
			t.Errorf("snapshot_version %v меньше загруженной версии %d", in.metric("snapshot_version"), last.Version)
		}
	})
}

// Сценарий 23 контракта: испорченный файл последней версии, откат к предыдущей.
func TestRestartWithCorruptedSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		in := e.start(true)
		in.waitReady()
		send(e.b, dataset.Regular(30000451, 2, at(1), "4.5 кг"))
		in.waitVersion(30000451, 2)
		var seen float64
		in.waitFor("рост snapshot_version на 3 после события", func() bool {
			if seen == 0 {
				seen = in.metric("snapshot_version")
			}
			return in.metric("snapshot_version") >= seen+3
		})
		in.stop()

		ms := manifests(t, e.snapDir)
		n := latest(ms).Version
		p := n - 1
		dir := filepath.Join(e.snapDir, strconv.FormatInt(n, 10))
		var biggest string
		var size int64
		entries, _ := os.ReadDir(dir)
		for _, ent := range entries {
			info, _ := ent.Info()
			if ent.Name() != manifestName && info.Size() > size {
				biggest, size = ent.Name(), info.Size()
			}
		}
		data, _ := os.ReadFile(filepath.Join(dir, biggest))
		data[len(data)/2] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, biggest), data, 0o644); err != nil {
			t.Fatal(err)
		}
		send(e.b, dataset.Regular(30000451, 3, at(2), "5.5 кг"))

		in = e.start(true)
		in.waitReady()
		if st, _ := in.state(30000451); st.Version != 3 || st.Cells["weight_kg"].Value != 5.5 {
			t.Errorf("30000451: %+v", st)
		}
		if st, _ := in.state(30000001); st.Cells["items_in_pack"].Status != "present" || st.Cells["items_in_pack"].Value != 0.0 {
			t.Errorf("особый артикул 30000001 после отката: %+v", st)
		}
		if in.metric("snapshot_load_total", "result", "crc_mismatch") != 1 || in.metric("snapshot_load_total", "result", "ok") != 1 ||
			in.metric("snapshot_load_total", "result", "missing") != 0 || in.metric("snapshot_load_total", "result", "schema_mismatch") != 0 {
			t.Error("snapshot_load_total после порчи: crc_mismatch 1, ok 1, остальные 0")
		}
		if in.result("applied") != 1 || in.result("duplicate")+in.result("stale")+in.result("error") != 0 {
			t.Errorf("после отката прочитано одно сообщение: applied=%v", in.result("applied"))
		}
		logs := in.logs.String()
		if !strings.Contains(logs, fmt.Sprintf(`"event":"snapshot_loaded","version":%d,"result":"crc_mismatch"`, n)) ||
			!strings.Contains(logs, fmt.Sprintf(`"event":"snapshot_loaded","version":%d,"result":"ok"`, p)) {
			t.Errorf("в логе нет записей snapshot_loaded для версий %d и %d", n, p)
		}
		in.waitFor("новая версия больше испорченной", func() bool { return in.metric("snapshot_version") > float64(n) })
	})
}

func TestDownWithoutSnapshotAndBootstrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.cfg.BootstrapFile = filepath.Join(t.TempDir(), "none.jsonl")
		in := e.start(true)
		in.waitFor("status: down", func() bool {
			rec := in.get("/health")
			return rec.Code == http.StatusServiceUnavailable && strings.Contains(rec.Body.String(), `"status":"down"`)
		})
		if rec := in.get("/v1/articles/30000101/state"); rec.Code != http.StatusServiceUnavailable {
			t.Errorf("состояние артикула без датасета: %d", rec.Code)
		}
		in.stop()
	})
}

func TestRunWithoutKafka(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		in := e.start(false)
		in.waitReady()
		body := in.get("/health").Body.String()
		if !strings.Contains(body, `"status":"degraded"`) || !strings.Contains(body, `"kafka":"down"`) {
			t.Errorf("без брокера сервис обслуживает батч и отвечает degraded: %s", body)
		}
		in.waitFor("снапшот без брокера", func() bool { return in.metric("snapshot_version") >= 1 })
		if m := latest(manifests(t, e.snapDir)); m.Rows() != 1000 || len(m.KafkaOffsets) != 0 {
			t.Errorf("манифест без брокера: %+v", m.KafkaOffsets)
		}
	})
}

// Сценарий 25 контракта: брокер пропал и вернулся, сервис не перезапускался.
func TestBrokerDownAndBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		// Снапшоты здесь не нужны: за DownAfter интервал 20 мс дал бы сотню
		// настоящих записей на диск.
		e.cfg.SnapshotInterval = time.Hour
		in := e.start(true)
		in.waitReady()

		e.b.Fail(1<<30, 1<<30, 0)
		in.waitFor("status: degraded", func() bool { return strings.Contains(in.get("/health").Body.String(), `"status":"degraded"`) })
		if st, code := in.state(30000101); code != http.StatusOK || st.Version != 1 {
			t.Errorf("чтение при недоступном брокере: %d", code)
		}

		send(e.b, dataset.Regular(30000461, 2, at(1), ""))
		e.b.Fail(0, 0, 0)
		in.waitFor("status: ok", func() bool { return strings.Contains(in.get("/health").Body.String(), `"status":"ok"`) })
		in.waitVersion(30000461, 2)
		if len(e.b.Letters()) != 0 {
			t.Error("недоступность брокера не должна отправлять сообщения в DLQ")
		}
	})
}

// Ядро перезапустилось без состояния, а запросов, событий и снапшотов нет:
// опрос Stats замечает это сам. Окно 503 loading в пузыре не наблюдается:
// перезагрузка не ждёт времени.
func TestCoreRestartWithoutTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.cfg.SnapshotInterval = time.Hour // снапшот не должен заметить рестарт раньше опроса
		in := e.start(true)
		in.waitReady()
		// Рестарт до записи о готовности опрос не счёл бы потерей состояния.
		in.waitFor("запись о готовности", func() bool { return strings.Contains(in.logs.String(), `"msg":"service is ready","rows":1000`) })
		in.core.Restart()
		in.waitFor("запись о потере состояния ядра", func() bool {
			return strings.Contains(in.logs.String(), `"msg":"core reports no dataset","event":"core_unavailable"`)
		})
		in.waitFor("перезагрузка датасета", func() bool { return in.metric("snapshot_load_total", "result", "missing") == 2 })
		in.waitReady()
		if in.metric("dataset_rows") != 1000 || in.metric("snapshot_load_total", "result", "missing") != 2 {
			t.Errorf("после перезагрузки: dataset_rows %v, snapshot_load_total{missing} %v", in.metric("dataset_rows"), in.metric("snapshot_load_total", "result", "missing"))
		}
		if st, _ := in.state(30000105); st.Version != 1 {
			t.Errorf("датасет после перезагрузки ядра: %+v", st)
		}
	})
}

// Порт HTTP занят: run завершается с ненулевым кодом, а не с 0.
func TestRunFailsWhenPortIsBusy(t *testing.T) {
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	t.Setenv("HTTP_ADDR", lis.Addr().String())
	t.Setenv("CORE_ADDR", "127.0.0.1:1")
	t.Setenv("KAFKA_BROKERS", config.KafkaOff)
	t.Setenv("BOOTSTRAP_FILE", filepath.Join(t.TempDir(), "none.jsonl"))
	t.Setenv("LOG_LEVEL", "error")
	code := make(chan int, 1)
	go func() { code <- run() }()
	select {
	case c := <-code:
		if c == 0 {
			t.Error("run вернул 0, хотя HTTP-сервер не запустился")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run не завершился после отказа HTTP-сервера")
	}
}

// Ядро перезапустилось без состояния, шлюз нет: шлюз возвращается в loading,
// заново передаёт каталог, загружает снапшот и продолжает чтение топика.
func TestCoreRestartWithoutState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		in := e.start(true)
		in.waitReady()
		send(e.b, dataset.Regular(30000471, 2, at(1), "2 кг"))
		in.waitVersion(30000471, 2)
		in.waitFor("снапшот после события", func() bool {
			return in.metric("overlay_rows") == 0 && fmt.Sprint(latest(manifests(t, e.snapDir)).KafkaOffsets) == fmt.Sprint(ends(e.b))
		})

		in.core.Restart()
		send(e.b, dataset.Regular(30000471, 3, at(2), "3 кг"))
		in.waitFor("перезагрузка ядра", func() bool { return strings.Contains(in.logs.String(), "core restarted without state") })
		in.waitReady()
		if st := in.waitVersion(30000471, 3); st.Cells["weight_kg"].Value != 3.0 {
			t.Errorf("30000471 после перезагрузки ядра: %+v", st)
		}
		if in.metric("snapshot_load_total", "result", "ok") < 1 {
			t.Error("после рестарта ядра шлюз загружает снапшот")
		}
		if st, _ := in.state(30000105); st.Version != 1 {
			t.Errorf("датасет после перезагрузки ядра: %+v", st)
		}
	})
}

// Ядро стартует позже шлюза: /health отвечает loading, пока ядро недоступно,
// затем шлюз подключается сам.
func TestCoreUnavailableAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		core := coretest.Start(t, e.snapDir)
		core.Stop()
		logs := &coretest.Logs{}
		in := &instance{t: t, app: assemble(options{Config: e.cfg, Core: core.Client, Source: e.b, DLQ: e.b}), logs: logs}
		ctx, cancel := context.WithCancel(logs.Ctx(context.Background()))
		done := make(chan struct{})
		go func() {
			in.app.app.Run(ctx)
			close(done)
		}()
		defer func() { cancel(); <-done }()
		in.waitFor("запись о недоступном ядре", func() bool { return strings.Contains(logs.String(), `"event":"core_unavailable"`) })
		if rec := in.get("/health"); rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"status":"loading"`) {
			t.Errorf("health без ядра: %d %s", rec.Code, rec.Body.String())
		}
		core.Restart()
		in.waitReady()
		if in.metric("dataset_rows") != 1000 {
			t.Errorf("dataset_rows %v", in.metric("dataset_rows"))
		}
	})
}
