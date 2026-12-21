// Package lifecycle ведёт жизненный цикл шлюза: передача каталога ядру,
// загрузка датасета из снапшота или файла бутстрапа, догон топика, готовность,
// расписание снапшотов и остановка (контракт, разделы 1 и 7). Если ядро
// перезапустилось без состояния, датасет загружается заново.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"example.com/card-attrs/gateway/internal/app/bootstrap"
	"example.com/card-attrs/gateway/internal/app/consumer"
	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
)

// Committer записывает offset в consumer group для внешнего мониторинга.
type Committer func(ctx context.Context, offsets map[int]int64) error

// Options собирает порты и параметры жизненного цикла. Source, DLQ и Commit
// равны nil при KAFKA_BROKERS=off.
type Options struct {
	Core     ports.Core
	Norm     *normalize.Normalizer
	Metrics  ports.Metrics
	Health   *health.State
	Source   ports.EventSource
	DLQ      ports.DeadLetter
	Commit   Committer
	Consumer consumer.Config // Start подставляет загрузка датасета

	CoreAddr         string // только для записи в лог
	KafkaGroup       string // только для записи в лог
	BootstrapFile    string
	SnapshotInterval time.Duration
}

// Паузы и сроки вызовов ядра.
const (
	corePause   = 500 * time.Millisecond // между попытками Init и загрузки
	callTimeout = 5 * time.Second        // на один вызов Init или LoadSnapshot
	logEvery    = 20                     // при повторах загрузки пишется первая неудача и каждая 20-я
	// bootstrapTimeout ограничивает загрузку файла бутстрапа целиком. Файл
	// проверки грузится за десятки миллисекунд (docs/measurements.md), срок
	// нужен, чтобы зависшее ядро давало повтор загрузки, а не вечное ожидание.
	bootstrapTimeout = 2 * time.Minute
	// Stats опрашивается по таймеру, чтобы рестарт ядра был заметен и без
	// запросов и событий.
	coreProbeInterval = 2 * time.Second
	// Остановка укладывается в сторожевой таймер точки входа, 9 секунд:
	// начатая запись снапшота по SIGTERM не отменяется и дописывается не
	// дольше snapshotTimeout, затем коммит группы, 7 + 1 = 8 секунд.
	snapshotTimeout = 7 * time.Second
	commitTimeout   = time.Second
)

// App ведёт жизненный цикл шлюза.
type App struct {
	Options
	lost chan struct{} // ядро перезапустилось без состояния
}

// New создаёт жизненный цикл. Данные не загружаются до вызова Run.
func New(opts Options) *App {
	return &App{Options: opts, lost: make(chan struct{}, 1)}
}

// CoreLost сообщает Run, что ядро перезапустилось без состояния.
func (a *App) CoreLost() {
	select {
	case a.lost <- struct{}{}:
	default:
	}
}

// Run загружает датасет, запускает консьюмер и снапшоты и работает до отмены
// контекста, дожидаясь консьюмера и начатого снапшота. Ошибки не возвращает:
// отказы компонентов уходят в лог и /health, а остановка бывает только по ctx.
func (a *App) Run(ctx context.Context) {
	for {
		offsets, ok := a.start(ctx)
		if ctx.Err() != nil {
			return
		}
		if !ok {
			a.Health.SetDown()
			<-ctx.Done()
			return
		}
		if !a.session(ctx, offsets) {
			return
		}
		a.Health.SetLoading()
		ports.Logger(ctx).Error("core restarted without state, loading the dataset again", "event", "core_unavailable")
	}
}

// session работает на загруженном датасете: консьюмер и цикл снапшотов.
// Возвращает true, если ядро потеряло состояние, и false по отмене ctx.
func (a *App) session(ctx context.Context, offsets map[int]int64) bool {
	select { // сигналы о потере ядра, пришедшие до загрузки, устарели
	case <-a.lost:
	default:
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var once sync.Once
	ready := func() {
		once.Do(func() {
			a.Health.SetReady()
			st, _ := a.Core.Stats(sctx) // при ошибке нулевые Stats: ready false и rows 0
			ports.Logger(sctx).Info("service is ready", "rows", st.DatasetRows)
			wg.Go(func() { a.runSnapshots(sctx) })
			wg.Go(func() { a.watchCore(sctx, st.Ready) })
		})
	}

	if a.Source == nil {
		ports.Logger(ctx).Warn("kafka is disabled, serving the loaded dataset without updates")
		ready()
	} else {
		cfg := a.Consumer
		cfg.Start = offsets
		cons := consumer.New(a.Source, a.DLQ, a.Core, a.Norm, cfg, a.Metrics, a.Health, ready)
		wg.Go(func() {
			err := cons.Run(sctx)
			switch {
			case errors.Is(err, consumer.ErrCoreLost):
				a.CoreLost()
			case err != nil && !errors.Is(err, context.Canceled):
				ports.Logger(sctx).Error("consumer stopped", "err", err.Error())
			}
		})
	}

	lost := false
	select {
	case <-ctx.Done():
	case <-a.lost:
		lost = true
	}
	cancel()
	wg.Wait()
	return lost
}

// start загружает датасет, повторяя попытки, пока ядро недоступно или
// отвергает вызов. Возвращает offset для консьюмера и false, если датасет
// загрузить не из чего.
func (a *App) start(ctx context.Context) (map[int]int64, bool) {
	attempts := false // попытки загрузки снапшота уже учтены в метрике и логе
	for failures := 0; ctx.Err() == nil; failures++ {
		offsets, ok, err := a.load(ctx, &attempts)
		if err == nil {
			return offsets, ok
		}
		if ctx.Err() != nil {
			break
		}
		if failures%logEvery == 0 {
			args := []any{"event", "core_unavailable", "addr", a.CoreAddr, "failures", failures + 1, "err", err.Error()}
			if ports.IsCoreRejected(err) {
				ports.Logger(ctx).Warn("core rejected the dataset loading, retrying", args...)
			} else {
				ports.Logger(ctx).Warn("core is not available, retrying", args...)
			}
		}
		select {
		case <-time.After(corePause):
		case <-ctx.Done():
		}
	}
	return nil, false
}

// load делает одну попытку загрузки: снапшот, иначе файл бутстрапа (контракт,
// раздел 7). Ошибка означает, что попытку нужно повторить. attempts не даёт
// посчитать попытки загрузки снапшота дважды при повторе после отказа
// Bootstrap: сценарий 1 ждёт missing ровно 1.
func (a *App) load(ctx context.Context, attempts *bool) (map[int]int64, bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	in, err := a.Core.Init(callCtx)
	cancel()
	if err != nil {
		return nil, false, fmt.Errorf("core Init: %w", err)
	}
	if in.SchemaHash != catalog.SchemaHash() {
		ports.Logger(ctx).Error("core computes another schema_hash for the catalog", "core", in.SchemaHash, "gateway", catalog.SchemaHash())
	}
	if in.Loaded {
		// Перезапустился только шлюз: чтение продолжается с offset ядра.
		if v := in.SnapshotVersion; v > 0 {
			a.setSnapshot(v, in.SnapshotAt)
		}
		ports.Logger(ctx).Info("core already holds the dataset", "snapshot_version", in.SnapshotVersion)
		return in.Offsets, true, nil
	}

	callCtx, cancel = context.WithTimeout(ctx, callTimeout)
	ls, err := a.Core.LoadSnapshot(callCtx)
	cancel()
	if err != nil {
		return nil, false, fmt.Errorf("core LoadSnapshot: %w", err)
	}
	for _, at := range ls.Attempts {
		if *attempts {
			break
		}
		a.Metrics.SnapshotLoad(at.Result)
		ports.Logger(ctx).Info("snapshot load attempt", "event", ports.EventSnapshotLoaded, "version", at.Version, "result", string(at.Result),
			"duration_ms", float64(at.Duration.Microseconds())/1000)
	}
	*attempts = true
	if ls.Error != "" {
		ports.Logger(ctx).Error("snapshot directory is not readable", "err", ls.Error)
	}
	if ls.Loaded {
		a.setSnapshot(ls.Version, ls.CreatedAt)
		ports.LogViewSwap(ctx, 0, 0, ls.Rows)
		return ls.Offsets, true, nil
	}

	start := time.Now()
	bctx, cancel := context.WithTimeout(ctx, bootstrapTimeout)
	res, err := bootstrap.Load(bctx, a.Core, a.BootstrapFile, a.Norm, a.Metrics.ObserveNormalized)
	cancel()
	if err != nil {
		if ports.IsCoreError(err) {
			return nil, false, fmt.Errorf("core Bootstrap: %w", err)
		}
		ports.Logger(ctx).Error("dataset cannot be loaded: no usable snapshot and no readable bootstrap file",
			"file", a.BootstrapFile, "err", err.Error())
		return nil, false, nil
	}
	ports.LogViewSwap(ctx, 0, 0, int64(res.Rows))
	ports.Logger(ctx).Info("bootstrap loaded", "event", "bootstrap", "file", a.BootstrapFile, "lines", res.Lines, "applied", res.Applied,
		"skipped", res.Skipped, "duration_ms", float64(time.Since(start).Microseconds())/1000)
	return nil, true, nil
}

func (a *App) setSnapshot(version int64, at time.Time) {
	a.Metrics.SetSnapshot(version, at)
	a.Health.SetSnapshot(version, at)
}

// runSnapshots вызывает WriteSnapshot раз в SNAPSHOT_INTERVAL, даже если
// данные не менялись. select выбирает готовый тикер наравне с отменой, поэтому
// контекст проверяется ещё раз: после отмены новая запись не начинается.
func (a *App) runSnapshots(ctx context.Context) {
	t := time.NewTicker(a.SnapshotInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if ctx.Err() != nil {
				return
			}
			a.writeSnapshot(ctx)
		}
	}
}

// watchCore опрашивает Stats ядра. Если ядро, уже сообщавшее ready, отвечает
// ready false, оно перезапустилось без состояния: сервис переходит в loading
// и загружает датасет заново. Пока ядро ни разу не сообщило ready, false
// потерей не считается: ядро может не заполнять это поле.
func (a *App) watchCore(ctx context.Context, ready bool) {
	t := time.NewTicker(coreProbeInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		st, err := a.Core.Stats(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, ports.ErrNotInitialized):
			a.CoreLost()
			return
		case err != nil:
		case st.Ready:
			ready = true
		case ready:
			a.Health.SetLoading()
			ports.Logger(ctx).Error("core reports no dataset", "event", "core_unavailable")
			a.CoreLost()
			return
		}
	}
}

func (a *App) writeSnapshot(ctx context.Context) {
	now := time.Now()
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), snapshotTimeout)
	w, err := a.Core.WriteSnapshot(callCtx, now)
	cancel()
	if err != nil {
		ports.Logger(ctx).Error("snapshot write failed", "event", "snapshot_failed", "err", err.Error())
		if errors.Is(err, ports.ErrNotInitialized) {
			a.CoreLost()
		}
		return
	}
	a.setSnapshot(w.Version, now)
	a.Metrics.ObserveSnapshotDuration(w.Duration)
	if w.Rebased {
		ports.LogViewSwap(ctx, w.OverlayRows, 0, w.DatasetRows)
	}
	ports.Logger(ctx).Info("snapshot written", "event", ports.EventSnapshotWritten, "version", w.Version, "rows", w.Rows,
		"files", w.Files, "duration_ms", float64(w.Duration.Microseconds())/1000, "kafka_offsets", w.Offsets)
	a.commit(ctx, w.Offsets)
}

// commit записывает offset снапшота в consumer group только для мониторинга:
// сервис их не читает, поэтому ошибка не важна. Коммит идёт и после SIGTERM,
// поэтому от ctx берутся только значения, а не отмена.
func (a *App) commit(ctx context.Context, offsets map[int]int64) {
	if a.Commit == nil || len(offsets) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := a.Commit(ctx, offsets); err != nil {
		ports.Logger(ctx).Debug("group offsets are not committed", "group", a.KafkaGroup, "err", err.Error())
	}
}
