// Package coretest поднимает двойник ядра в процессе теста: сервер core.proto
// на картах Go поверх bufconn. Двойник нужен и тестам шлюза, и тесту
// TestDoubleFollowsProtocol в checks/internal/app/protocol, поэтому пакет
// лежит в корне модуля и не импортирует ни шлюз, ни проверки.
package coretest

import (
	"context"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Core держит двойник и соединение с ним. Conn переживает Restart: новый
// сервер слушает новый bufconn, а соединение переподключается к нему само.
type Core struct {
	Conn *grpc.ClientConn
	dir  string

	mu  sync.Mutex
	srv *grpc.Server
	lis *bufconn.Listener
}

// Start поднимает двойник со снапшотами в dir (16 партиций, 3 версии). Ядро
// и соединение закрываются в конце теста.
func Start(tb testing.TB, dir string) *Core {
	tb.Helper()
	c := &Core{dir: dir}
	c.serve()
	conn, err := grpc.NewClient("passthrough:///core",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			c.mu.Lock()
			lis := c.lis
			c.mu.Unlock()
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		tb.Fatal(err)
	}
	c.Conn = conn
	tb.Cleanup(func() {
		_ = conn.Close()
		c.Stop()
	})
	return c
}

func (c *Core) serve() {
	lis := bufconn.Listen(1 << 20)
	// WaitForHandlers: Stop дожидается начатых вызовов, иначе запись снапшота
	// остановленного ядра продолжалась бы параллельно с новым ядром.
	srv := grpc.NewServer(grpc.WaitForHandlers(true))
	corev1.RegisterCoreServer(srv, newDouble(c.dir, 16, 3))
	go func() { _ = srv.Serve(lis) }() // Serve возвращает ошибку только после Stop
	c.mu.Lock()
	c.srv, c.lis = srv, lis
	c.mu.Unlock()
}

// Stop останавливает ядро: вызовы клиента получают UNAVAILABLE.
func (c *Core) Stop() {
	c.mu.Lock()
	srv := c.srv
	c.mu.Unlock()
	srv.Stop()
}

// Restart запускает новое ядро на том же каталоге снапшотов, без состояния в
// памяти, как после рестарта контейнера.
func (c *Core) Restart() {
	c.Stop()
	c.serve()
}
