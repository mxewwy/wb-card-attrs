// Package query выполняет сценарии чтения шлюза: батч и состояние одного артикула
// (контракт, раздел 2). HTTP остаётся в адаптере httpapi.
package query

import (
	"context"
	"errors"

	"example.com/card-attrs/gateway/internal/app/health"
	"example.com/card-attrs/gateway/internal/ports"
)

// ErrNotReady означает, что датасет ещё не загружен или дельты не догнаны.
var ErrNotReady = errors.New("dataset is loading")

// Service выполняет сценарии чтения.
type Service struct {
	core   ports.CoreReader
	health *health.State
	// onCoreLost вызывается, если ядро ответило, что не инициализировано.
	onCoreLost func()
}

// New создаёт сценарии чтения. onCoreLost может быть nil.
func New(core ports.CoreReader, state *health.State, onCoreLost func()) *Service {
	return &Service{core: core, health: state, onCoreLost: onCoreLost}
}

// Ready сообщает, обслуживает ли сервис батч и состояние артикула.
func (s *Service) Ready() bool { return s.health.Ready() }

// Batch возвращает колонки ключей keys (номера колонок каталога) по
// артикулам articles. Ошибка это ErrNotReady или отказ ядра.
func (s *Service) Batch(ctx context.Context, articles []int64, keys []int) (ports.LookupResult, error) {
	if !s.Ready() {
		return ports.LookupResult{}, ErrNotReady
	}
	resp, err := s.core.Lookup(ctx, articles, keys)
	if err != nil {
		s.coreFailed(ctx, err)
	}
	return resp, err
}

// State возвращает строку одного артикула. Ошибка это ErrNotReady или отказ
// ядра; отсутствующий артикул это StateResult с Found false.
func (s *Service) State(ctx context.Context, article int64) (ports.StateResult, error) {
	if !s.Ready() {
		return ports.StateResult{}, ErrNotReady
	}
	row, err := s.core.State(ctx, article)
	if err != nil {
		s.coreFailed(ctx, err)
	}
	return row, err
}

// coreFailed пишет отказ ядра в лог и сообщает о потере его состояния.
// Запрос, отменённый клиентом, отказом ядра не считается.
func (s *Service) coreFailed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, ports.ErrProtocolViolation) {
		ports.Logger(ctx).Warn("core returned an invalid response", "event", "core_unavailable", "err", err.Error())
	} else {
		ports.Logger(ctx).Warn("core call failed", "event", "core_unavailable", "err", err.Error())
	}
	if errors.Is(err, ports.ErrNotInitialized) && s.onCoreLost != nil {
		s.onCoreLost()
	}
}
