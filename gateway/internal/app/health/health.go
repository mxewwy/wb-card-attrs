// Package health хранит состояние для GET /health (контракт, раздел 2).
// Обработчик только читает его и не ходит ни в брокер, ни в ядро, поэтому
// отвечает быстро при любом отказе.
package health

import (
	"sync"
	"time"
)

// Статусы сервиса.
const (
	StatusLoading  = "loading"
	StatusOK       = "ok"
	StatusDegraded = "degraded"
	StatusDown     = "down"
)

type phase int

const (
	phaseLoading phase = iota
	phaseReady
	phaseDown
)

// Snapshot повторяет блок snapshot ответа /health.
type Snapshot struct {
	Version    int64    `json:"version"`
	AgeSeconds *float64 `json:"age_seconds"`
}

// Consumer повторяет блок consumer ответа /health.
type Consumer struct {
	Lag *int64 `json:"lag"`
}

// Report отдаётся телом ответа /health.
type Report struct {
	Status   string   `json:"status"`
	Snapshot Snapshot `json:"snapshot"`
	Consumer Consumer `json:"consumer"`
	Kafka    string   `json:"kafka"`
}

// State хранит фазу сервиса и всё, что отдаёт /health; методы безопасны для
// параллельного вызова.
type State struct {
	mu          sync.RWMutex
	phase       phase
	kafkaUp     bool
	coreUp      bool
	lag         map[int]int64
	partitions  int
	snapVersion int64
	snapAt      time.Time
}

// New создаёт состояние loading. kafkaUp ложно, если сервис запущен без брокера.
func New(kafkaUp bool) *State {
	return &State{kafkaUp: kafkaUp, coreUp: true, lag: map[int]int64{}}
}

func (s *State) update(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

// SetLoading возвращает сервис в loading, пока датасет загружается заново.
func (s *State) SetLoading() { s.update(func() { s.phase = phaseLoading }) }

// SetReady переводит сервис в готовность: датасет загружен и дельты догнаны.
func (s *State) SetReady() { s.update(func() { s.phase = phaseReady }) }

// SetDown фиксирует, что датасет загрузить не из чего.
func (s *State) SetDown() { s.update(func() { s.phase = phaseDown }) }

// SetCore запоминает доступность ядра; без ядра готовый сервис degraded.
func (s *State) SetCore(up bool) { s.update(func() { s.coreUp = up }) }

// SetKafka запоминает доступность брокера.
func (s *State) SetKafka(up bool) { s.update(func() { s.kafkaUp = up }) }

// SetPartitions запоминает число партиций: отставание известно, когда оно
// получено по каждой.
func (s *State) SetPartitions(n int) { s.update(func() { s.partitions = n }) }

// SetLag запоминает последнее известное отставание по партиции.
func (s *State) SetLag(partition int, lag int64) { s.update(func() { s.lag[partition] = lag }) }

// SetSnapshot запоминает версию и время последнего снапшота.
func (s *State) SetSnapshot(version int64, at time.Time) {
	s.update(func() { s.snapVersion, s.snapAt = version, at })
}

// Ready сообщает, обслуживает ли сервис батч и состояние артикула.
func (s *State) Ready() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.phase == phaseReady
}

// Report собирает ответ /health. serving истинно для ok и degraded (ответ
// 200), ложно для loading и down (503).
func (s *State) Report(now time.Time) (serving bool, r Report) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r = Report{Kafka: "up", Snapshot: Snapshot{Version: s.snapVersion}}
	if !s.kafkaUp {
		r.Kafka = "down"
	}
	if s.snapVersion > 0 {
		age := max(now.Sub(s.snapAt).Seconds(), 0)
		r.Snapshot.AgeSeconds = &age
	}
	if s.partitions > 0 && len(s.lag) >= s.partitions {
		var total int64
		for _, l := range s.lag {
			total += l
		}
		r.Consumer.Lag = &total
	}
	switch {
	case s.phase == phaseDown:
		r.Status = StatusDown
	case s.phase == phaseLoading:
		r.Status = StatusLoading
	case !s.kafkaUp || !s.coreUp:
		r.Status = StatusDegraded
	default:
		r.Status = StatusOK
	}
	return s.phase == phaseReady, r
}
