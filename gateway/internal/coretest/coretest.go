// Package coretest собирает обвязку тестов шлюза: двойник ядра из
// internal/coretest с клиентом coregrpc, брокер в памяти и буфер лога. Тесты
// шлюза не ждут ядра практиканта и Kafka.
package coretest

import (
	"testing"

	"example.com/card-attrs/gateway/internal/adapters/out/coregrpc"
	double "example.com/card-attrs/internal/coretest"
)

// Core поднимает двойник ядра в процессе теста.
type Core struct {
	Client *coregrpc.Client
	core   *double.Core
}

// Start поднимает двойник со снапшотами в dir (16 партиций, 3 версии) и
// возвращает клиент. Ядро останавливается в конце теста.
func Start(tb testing.TB, dir string) *Core {
	tb.Helper()
	core := double.Start(tb, dir)
	return &Core{Client: coregrpc.New(core.Conn), core: core}
}

// Stop останавливает ядро: вызовы клиента получают UNAVAILABLE.
func (c *Core) Stop() { c.core.Stop() }

// Restart запускает новое ядро на том же каталоге снапшотов, без состояния в
// памяти, как после рестарта контейнера.
func (c *Core) Restart() { c.core.Restart() }
