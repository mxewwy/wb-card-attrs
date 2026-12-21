package main

import (
	"net/http"

	"example.com/card-attrs/gateway/internal/adapters/in/httpapi"
	"example.com/card-attrs/gateway/internal/adapters/out/coregrpc"
	"example.com/card-attrs/gateway/internal/adapters/out/metrics"
	"example.com/card-attrs/gateway/internal/app/consumer"
	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/app/lifecycle"
	"example.com/card-attrs/gateway/internal/app/query"
	"example.com/card-attrs/gateway/internal/config"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
)

// Точка сборки шлюза: адаптеры подключаются к портам сценариев.

// Source, DLQ и Commit равны nil при KAFKA_BROKERS=off.
type options struct {
	Config config.Config
	Core   *coregrpc.Client
	Source ports.EventSource
	DLQ    ports.DeadLetter
	Commit lifecycle.Committer
}

// service собран и не загружает данные до app.Run. handler до загрузки
// датасета отвечает loading и not_ready; логгер он берёт из контекста запроса.
type service struct {
	app     *lifecycle.App
	handler http.Handler
	Metrics *metrics.Registry
	Health  *health.State
}

func assemble(opts options) *service {
	cfg := opts.Config
	s := &service{Metrics: metrics.New(cfg.KafkaTopicUpdated, opts.Core.Stats), Health: health.New(opts.Source != nil)}
	opts.Core.OnState(s.Health.SetCore)
	lo := lifecycle.Options{
		Core: opts.Core, Source: opts.Source, DLQ: opts.DLQ, Metrics: s.Metrics, Health: s.Health, Commit: opts.Commit,
		Norm:     normalize.New(cfg.ResolveSpecsFirst),
		Consumer: consumer.Config{Topic: cfg.KafkaTopicUpdated, MaxAttempts: cfg.ConsumerMaxAttempts, RetryBase: cfg.ConsumerRetryBase},
		CoreAddr: cfg.CoreAddr, KafkaGroup: cfg.KafkaGroup, BootstrapFile: cfg.BootstrapFile, SnapshotInterval: cfg.SnapshotInterval,
	}
	s.app = lifecycle.New(lo)
	reads := query.New(opts.Core, s.Health, s.app.CoreLost)
	s.handler = httpapi.Router(httpapi.Deps{
		Query: reads, Health: s.Health, Metrics: s.Metrics, MetricsHandler: s.Metrics.Handler(), BatchMax: cfg.BatchMax,
	})
	return s
}
