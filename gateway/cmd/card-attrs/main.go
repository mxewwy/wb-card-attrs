// Команда card-attrs это шлюз сервиса атрибутов карточек и точка его сборки:
// читает конфигурацию, создаёт адаптеры и подключает их к сценариям
// (service.go).
package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	kafkain "example.com/card-attrs/gateway/internal/adapters/in/kafka"
	"example.com/card-attrs/gateway/internal/adapters/out/coregrpc"
	kafkaout "example.com/card-attrs/gateway/internal/adapters/out/kafka"
	"example.com/card-attrs/gateway/internal/adapters/out/logx"
	"example.com/card-attrs/gateway/internal/config"
	"example.com/card-attrs/gateway/internal/ports"
)

// shutdownBudget задаёт сторожевой таймер остановки: контракт даёт 10 секунд
// (раздел 1), секунда остаётся запасом. Слагаемые расписаны в lifecycle.
const shutdownBudget = 9 * time.Second

// httpShutdownTimeout ограничивает дописывание начатых HTTP-запросов.
const httpShutdownTimeout = 3 * time.Second

func main() { os.Exit(run()) }

func run() int {
	cfg, err := config.Load()
	if err != nil {
		logx.New(os.Stdout, "info").Error("invalid configuration", "err", err.Error())
		return 2
	}
	log := logx.New(os.Stdout, cfg.LogLevel)
	// Логгер кладётся в корневой контекст один раз: сценарии и адаптеры берут
	// его оттуда, а не получают полем или параметром.
	base := ports.WithLogger(context.Background(), log)

	core, err := coregrpc.Dial(cfg.CoreAddr)
	if err != nil {
		log.Error("core client cannot be created", "addr", cfg.CoreAddr, "err", err.Error())
		return 2
	}
	defer core.Close()
	opts := options{Config: cfg, Core: core}
	if cfg.KafkaEnabled() {
		client := kafkain.New(cfg.KafkaBrokers, cfg.KafkaTopicUpdated)
		defer client.Close()
		dlq := kafkaout.NewDLQ(cfg.KafkaBrokers, cfg.KafkaTopicDLQ)
		defer dlq.Close()
		opts.Source, opts.DLQ = client, dlq
		opts.Commit = func(ctx context.Context, offsets map[int]int64) error {
			return client.CommitOffsets(ctx, cfg.KafkaGroup, offsets)
		}
	}
	service := assemble(opts)

	ctx, stop := signal.NotifyContext(base, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Запросы получают логгер от base, а не от ctx: SIGTERM не отменяет
	// запросы, которые Shutdown дописывает.
	srv := &http.Server{
		Addr: cfg.HTTPAddr, Handler: service.handler, ReadHeaderTimeout: 5 * time.Second,
		BaseContext: func(net.Listener) context.Context { return base },
	}
	var httpFailed atomic.Bool // порт занят или сервер упал: процесс завершается с ошибкой
	go func() {
		log.Info("http listening", "addr", cfg.HTTPAddr, "core", cfg.CoreAddr, "batch_max", cfg.BatchMax,
			"snapshot_interval", cfg.SnapshotInterval.String(), "resolve_specs_first", cfg.ResolveSpecsFirst)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "err", err.Error())
			httpFailed.Store(true)
			stop()
		}
	}()

	finished := make(chan struct{}) // run вернулся, сторожевой таймер не нужен
	defer close(finished)
	go func() {
		<-ctx.Done()
		select {
		case <-time.After(shutdownBudget):
			log.Error("shutdown budget exceeded, exiting")
			os.Exit(1)
		case <-finished:
		}
	}()

	// HTTP-сервер останавливается параллельно с жизненным циклом, иначе его
	// срок прибавлялся бы к сроку начатого снапшота.
	httpStopped := make(chan struct{})
	go func() {
		defer close(httpStopped)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Error("http server shutdown failed", "err", err.Error())
		}
	}()

	service.app.Run(ctx)
	<-httpStopped
	if httpFailed.Load() {
		log.Error("stopped after http server failure")
		return 1
	}
	log.Info("stopped")
	return 0
}
