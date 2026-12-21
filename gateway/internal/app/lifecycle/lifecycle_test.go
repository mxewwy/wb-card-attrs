package lifecycle

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/card-attrs/gateway/internal/adapters/out/metrics"
	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/coretest"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Жизненный цикл целиком проверяют тесты в gateway/cmd/card-attrs. Здесь
// пути, которые двойник ядра не воспроизводит: отказы ядра в нужный момент и
// запись снапшота, начатая до остановки.

// Ответами fakeCore управляет тест; поля читаются под mu.
type fakeCore struct {
	mu            sync.Mutex
	initErrs      []error // ответы Init по очереди, затем успех
	loaded        bool    // Init сообщает, что датасет уже загружен
	bootstrapErrs []error // ответы Bootstrap по очереди, затем успех
	loadCalls     int
	ready         bool // поле ready ответа Stats
	// writeStarted закрывается при входе в WriteSnapshot, release отпускает
	// вызов; writeCtxErr это ошибка контекста вызова в момент возврата.
	writeStarted chan struct{}
	release      chan struct{}
	writeCtxErr  error
	writes       int
}

func (f *fakeCore) Init(context.Context) (ports.InitResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.initErrs) > 0 {
		err := f.initErrs[0]
		f.initErrs = f.initErrs[1:]
		return ports.InitResult{}, err
	}
	return ports.InitResult{SchemaHash: catalog.SchemaHash(), Loaded: f.loaded}, nil
}

func (f *fakeCore) LoadSnapshot(context.Context) (ports.LoadSnapshotResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loadCalls++
	return ports.LoadSnapshotResult{Attempts: []ports.LoadAttempt{{Result: ports.AttemptMissing}}}, nil
}

func (f *fakeCore) Bootstrap(_ context.Context, produce func(send func(*catalog.Row) error) error) (ports.BootstrapResult, error) {
	f.mu.Lock()
	var err error
	if len(f.bootstrapErrs) > 0 {
		err = f.bootstrapErrs[0]
		f.bootstrapErrs = f.bootstrapErrs[1:]
	}
	f.mu.Unlock()
	if err != nil {
		return ports.BootstrapResult{}, err
	}
	n := int64(0)
	if err := produce(func(*catalog.Row) error { n++; return nil }); err != nil {
		return ports.BootstrapResult{}, err
	}
	return ports.BootstrapResult{Rows: n, Applied: n}, nil
}

func (f *fakeCore) Apply(context.Context, []*catalog.Row, map[int]int64) (ports.ApplyResult, error) {
	return ports.ApplyResult{}, nil
}

func (f *fakeCore) Lookup(context.Context, []int64, []int) (ports.LookupResult, error) {
	return ports.LookupResult{}, nil
}

func (f *fakeCore) State(context.Context, int64) (ports.StateResult, error) {
	return ports.StateResult{}, nil
}

func (f *fakeCore) Stats(context.Context) (ports.Stats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return ports.Stats{Ready: f.ready, DatasetRows: 1000}, nil
}

func (f *fakeCore) WriteSnapshot(ctx context.Context, _ time.Time) (ports.WriteSnapshotResult, error) {
	f.mu.Lock()
	f.writes++
	started, release := f.writeStarted, f.release
	f.mu.Unlock()
	if started != nil {
		close(started)
		<-release
	}
	f.mu.Lock()
	f.writeCtxErr = ctx.Err()
	f.mu.Unlock()
	return ports.WriteSnapshotResult{Version: 1, Rows: 1000, Files: 16}, nil
}

type harness struct {
	app    *App
	core   *fakeCore
	m      *metrics.Registry
	health *health.State
	logs   *coretest.Logs
}

// newHarness собирает жизненный цикл без брокера поверх fakeCore с файлом
// бутстрапа проверки.
func newHarness(t *testing.T, core *fakeCore, interval time.Duration) *harness {
	t.Helper()
	file := filepath.Join(t.TempDir(), "bootstrap.jsonl")
	if err := os.WriteFile(file, dataset.Bootstrap(), 0o644); err != nil {
		t.Fatal(err)
	}
	h := &harness{core: core, m: metrics.New("card-events", nil), health: health.New(false), logs: &coretest.Logs{}}
	h.app = New(Options{
		Core: core, Norm: normalize.New([]string{"weight_kg"}), Metrics: h.m, Health: h.health,
		BootstrapFile: file, SnapshotInterval: interval,
	})
	return h
}

// run запускает жизненный цикл с логгером в буфер harness в контексте, как
// это делает точка входа.
func (h *harness) run(ctx context.Context) chan struct{} {
	ctx = h.logs.Ctx(ctx)
	done := make(chan struct{})
	go func() {
		h.app.Run(ctx)
		close(done)
	}()
	return done
}

// Отказ Bootstrap повторяет загрузку целиком, но попытка загрузки снапшота
// учитывается один раз: сценарий 1 ждёт missing ровно 1.
func TestSnapshotAttemptsCountedOncePerStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := &fakeCore{bootstrapErrs: []error{&ports.CoreError{Err: status.Error(codes.Unavailable, "connection refused")}}}
		h := newHarness(t, core, time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		done := h.run(ctx)
		synctest.Wait()
		for !h.health.Ready() {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
		core.mu.Lock()
		calls := core.loadCalls
		core.mu.Unlock()
		if calls != 2 {
			t.Fatalf("LoadSnapshot вызван %d раз, ожидалось 2: повтор после отказа Bootstrap", calls)
		}
		if v, _ := h.m.Value("snapshot_load_total", "result", "missing"); v != 1 {
			t.Errorf("snapshot_load_total{missing} %v, ожидалось 1", v)
		}
		if got := strings.Count(h.logs.String(), `"event":"snapshot_loaded"`); got != 1 {
			t.Errorf("записей snapshot_loaded %d, ожидалось 1", got)
		}
		if !strings.Contains(h.logs.String(), `"msg":"core is not available, retrying"`) || !strings.Contains(h.logs.String(), `core Bootstrap: rpc error: code = Unavailable`) {
			t.Errorf("запись о повторе без имени вызова:\n%s", h.logs.String())
		}
	})
}

// Ядро отвергло Init (другой каталог): запись говорит, что ядро отвергло
// загрузку, и несёт ответ ядра; повторы прореживаются.
func TestInitRejectedIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rejected := &ports.CoreError{Err: status.Error(codes.FailedPrecondition, "core is initialized with another catalog"), Rejected: true}
		errs := make([]error, 25)
		for i := range errs {
			errs[i] = rejected
		}
		core := &fakeCore{initErrs: errs}
		h := newHarness(t, core, time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		done := h.run(ctx)
		for !h.health.Ready() {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
		logs := h.logs.String()
		want := `"msg":"core rejected the dataset loading, retrying","event":"core_unavailable"`
		if got := strings.Count(logs, want); got != 2 {
			t.Errorf("записей об отвергнутом Init %d на 25 отказов, ожидалось 2:\n%s", got, logs)
		}
		if !strings.Contains(logs, `"err":"core Init: rpc error: code = FailedPrecondition desc = core is initialized with another catalog"`) {
			t.Errorf("в записи нет ответа ядра:\n%s", logs)
		}
		if strings.Contains(logs, "core is not available") {
			t.Errorf("отвергнутый Init записан как недоступность ядра:\n%s", logs)
		}
	})
}

// Остановка во время записи снапшота: запись дописывается, Run ждёт её,
// новая не начинается.
func TestShutdownWaitsForStartedSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := &fakeCore{loaded: true, ready: true, writeStarted: make(chan struct{}), release: make(chan struct{})}
		h := newHarness(t, core, 20*time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		done := h.run(ctx)
		<-core.writeStarted
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("Run вернулся, не дождавшись начатой записи снапшота")
		default:
		}
		close(core.release)
		<-done
		core.mu.Lock()
		defer core.mu.Unlock()
		if core.writeCtxErr != nil {
			t.Errorf("начатая запись получила отменённый контекст: %v", core.writeCtxErr)
		}
		if core.writes != 1 {
			t.Errorf("записей снапшота %d, после отмены новая не начинается", core.writes)
		}
		if !strings.Contains(h.logs.String(), `"event":"snapshot_written","version":1`) {
			t.Errorf("начатая запись не дописана:\n%s", h.logs.String())
		}
	})
}

// Ядро, уже сообщавшее ready, отвечает ready false: опрос Stats переводит
// сервис в loading и загружает датасет заново.
func TestCoreProbeDetectsLostState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := &fakeCore{loaded: true, ready: true}
		h := newHarness(t, core, time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		done := h.run(ctx)
		defer func() { cancel(); <-done }()
		for !h.health.Ready() {
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(3 * coreProbeInterval)
		if !h.health.Ready() || strings.Contains(h.logs.String(), "core reports no dataset") {
			t.Fatal("ядро с ready true не считается потерявшим состояние")
		}

		core.mu.Lock()
		core.ready, core.loaded = false, false
		core.mu.Unlock()
		time.Sleep(coreProbeInterval + time.Millisecond)
		synctest.Wait()
		if !strings.Contains(h.logs.String(), `"msg":"core reports no dataset","event":"core_unavailable"`) {
			t.Fatalf("опрос не заметил потерю состояния:\n%s", h.logs.String())
		}
		for !h.health.Ready() {
			time.Sleep(10 * time.Millisecond)
		}
		core.mu.Lock()
		calls := core.loadCalls
		core.mu.Unlock()
		if calls != 1 || !strings.Contains(h.logs.String(), "core restarted without state, loading the dataset again") {
			t.Errorf("датасет не загружен заново: LoadSnapshot %d раз", calls)
		}
	})
}

// Ядро не заполняет ready: опрос не перезагружает его.
func TestCoreProbeIgnoresCoreWithoutReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := &fakeCore{loaded: true}
		h := newHarness(t, core, time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		done := h.run(ctx)
		for !h.health.Ready() {
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(5 * coreProbeInterval)
		cancel()
		<-done
		if strings.Contains(h.logs.String(), "core reports no dataset") {
			t.Errorf("ядро без поля ready перезагружено:\n%s", h.logs.String())
		}
	})
}
