// Package coregrpc это клиент шлюза к ядру по gRPC (proto/core/v1/core.proto),
// реализация ports.Core. Перевод типов в обе стороны лежит в convert.go.
// Ответ "ядро не инициализировано" становится ports.ErrNotInitialized,
// остальные отказы и ответы не по протоколу *ports.CoreError.
package coregrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/ports"
	corev1 "example.com/card-attrs/proto/core/v1"
)

const chunkRows = 512

// maxMsgBytes ограничивает сообщение gRPC в обе стороны. Батч на 1000
// артикулов занимает десятки килобайт; предел по умолчанию 4 МБ поднят с
// запасом для Apply и Bootstrap.
const maxMsgBytes = 64 << 20

// Сроки вызовов, если у контекста нет срока короче. Батч на 100 артикулов
// ядро отдаёт за миллисекунды (docs/measurements.md), поэтому секунда на
// Lookup и State означает зависшее ядро. Сроки Init, LoadSnapshot, Bootstrap
// и WriteSnapshot задаёт жизненный цикл.
const (
	readTimeout  = time.Second
	applyTimeout = 5 * time.Second
	statsTimeout = 2 * time.Second
)

// Client ходит в ядро по gRPC; методы безопасны для параллельного вызова.
type Client struct {
	conn    *grpc.ClientConn
	rpc     corev1.CoreClient
	observe atomic.Pointer[func(up bool)]
}

var _ ports.Core = (*Client)(nil)

// Dial создаёт клиент ядра по адресу host:port. Соединение ленивое и
// восстанавливается после обрыва, поэтому ядро может стартовать позже шлюза.
func Dial(addr string) (*Client, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsgBytes), grpc.MaxCallSendMsgSize(maxMsgBytes)),
	)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, rpc: corev1.NewCoreClient(conn)}, nil
}

// New создаёт клиент поверх готового соединения, для тестов.
func New(conn grpc.ClientConnInterface) *Client {
	return &Client{rpc: corev1.NewCoreClient(conn)}
}

// Close закрывает соединение, открытое Dial.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// OnState задаёт наблюдателя доступности ядра: false после ошибки транспорта,
// true после любого ответа ядра.
func (c *Client) OnState(f func(up bool)) { c.observe.Store(&f) }

// reportState сообщает наблюдателю о доступности ядра по итогу вызова. Отмену
// вызывающим наблюдатель не получает: о ядре она ничего не говорит.
func (c *Client) reportState(err error) {
	code := status.Code(err)
	if f := c.observe.Load(); f != nil && (err == nil || code != codes.Canceled) {
		(*f)(!unavailable(code))
	}
}

// check сообщает наблюдателю о доступности ядра и переводит ошибку вызова:
// FAILED_PRECONDITION в ErrNotInitialized, остальное в *ports.CoreError.
func (c *Client) check(err error) error {
	c.reportState(err)
	if status.Code(err) == codes.FailedPrecondition {
		return fmt.Errorf("%w: %s", ports.ErrNotInitialized, status.Convert(err).Message())
	}
	return coreErr(err)
}

// unavailable сообщает, что ядро не ответило. Остальные коды означают, что
// ядро ответило и отвергло вызов.
func unavailable(code codes.Code) bool {
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	}
	return false
}

// coreErr помечает ошибку gRPC как отказ ядра; прочие ошибки возвращает как есть.
func coreErr(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		return &ports.CoreError{Err: err, Rejected: !unavailable(st.Code())}
	}
	return err
}

// bounded добавляет к контексту предельный срок d, если срока короче у него нет.
func bounded(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= d {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

// Init передаёт ядру каталог шлюза. FAILED_PRECONDITION здесь означает другой
// каталог в ядре: это отказ, а не ErrNotInitialized, повторная загрузка не поможет.
func (c *Client) Init(ctx context.Context) (ports.InitResult, error) {
	resp, err := c.rpc.Init(ctx, initRequest(catalog.Keys()))
	if err != nil && status.Code(err) == codes.FailedPrecondition {
		c.reportState(err)
		return ports.InitResult{}, coreErr(err)
	}
	if err = c.check(err); err != nil {
		return ports.InitResult{}, err
	}
	return initResult(resp), nil
}

// LoadSnapshot просит ядро загрузить последнюю пригодную версию снапшота.
func (c *Client) LoadSnapshot(ctx context.Context) (ports.LoadSnapshotResult, error) {
	resp, err := c.rpc.LoadSnapshot(ctx, &corev1.LoadSnapshotRequest{})
	if err = c.check(err); err != nil {
		return ports.LoadSnapshotResult{}, err
	}
	return loadSnapshotResult(resp)
}

// Bootstrap передаёт ядру строки бутстрапа потоком.
func (c *Client) Bootstrap(ctx context.Context, produce func(send func(*catalog.Row) error) error) (ports.BootstrapResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.rpc.Bootstrap(ctx)
	if err != nil {
		return ports.BootstrapResult{}, c.check(err)
	}
	chunk := &corev1.BootstrapChunk{Rows: make([]*corev1.Row, 0, chunkRows)}
	flush := func() error {
		if len(chunk.Rows) == 0 {
			return nil
		}
		if err := stream.Send(chunk); err != nil {
			return err
		}
		chunk = &corev1.BootstrapChunk{Rows: make([]*corev1.Row, 0, chunkRows)}
		return nil
	}
	err = produce(func(r *catalog.Row) error {
		chunk.Rows = append(chunk.Rows, rowToProto(r))
		if len(chunk.Rows) == chunkRows {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if errors.Is(err, io.EOF) {
		// Send возвращает io.EOF, если ядро прервало поток; причина приходит в CloseAndRecv.
		_, err = stream.CloseAndRecv()
		return ports.BootstrapResult{}, c.check(err)
	}
	if err != nil {
		return ports.BootstrapResult{}, coreErr(err)
	}
	resp, err := stream.CloseAndRecv()
	if err = c.check(err); err != nil {
		return ports.BootstrapResult{}, err
	}
	return ports.BootstrapResult{Rows: resp.GetRows(), Applied: resp.GetApplied(), Rejected: resp.GetRejected()}, nil
}

// Lookup запрашивает закодированные колонки батча.
func (c *Client) Lookup(ctx context.Context, articles []int64, keys []int) (ports.LookupResult, error) {
	ks := make([]uint32, len(keys))
	for i, k := range keys {
		ks[i] = uint32(k)
	}
	ctx, cancel := bounded(ctx, readTimeout)
	defer cancel()
	resp, err := c.rpc.Lookup(ctx, &corev1.LookupRequest{Articles: articles, Keys: ks})
	if err = c.check(err); err != nil {
		return ports.LookupResult{}, err
	}
	return lookupResult(resp, len(articles), keys)
}

// State запрашивает строку одного артикула.
func (c *Client) State(ctx context.Context, article int64) (ports.StateResult, error) {
	ctx, cancel := bounded(ctx, readTimeout)
	defer cancel()
	resp, err := c.rpc.State(ctx, &corev1.StateRequest{Article: article})
	if err = c.check(err); err != nil {
		return ports.StateResult{}, err
	}
	return stateResult(resp)
}

// Apply передаёт строки микробатча в порядке сообщений и новые offsets.
func (c *Client) Apply(ctx context.Context, rows []*catalog.Row, offsets map[int]int64) (ports.ApplyResult, error) {
	req := &corev1.ApplyRequest{Rows: make([]*corev1.Row, len(rows)), Offsets: make(map[int32]int64, len(offsets))}
	for i, r := range rows {
		req.Rows[i] = rowToProto(r)
	}
	for p, off := range offsets {
		req.Offsets[int32(p)] = off
	}
	ctx, cancel := bounded(ctx, applyTimeout)
	defer cancel()
	resp, err := c.rpc.Apply(ctx, req)
	if err = c.check(err); err != nil {
		return ports.ApplyResult{}, err
	}
	return applyResult(resp, len(rows))
}

// WriteSnapshot просит ядро записать версию снапшота.
func (c *Client) WriteSnapshot(ctx context.Context, now time.Time) (ports.WriteSnapshotResult, error) {
	resp, err := c.rpc.WriteSnapshot(ctx, &corev1.WriteSnapshotRequest{NowUnixMs: now.UnixMilli()})
	if err = c.check(err); err != nil {
		return ports.WriteSnapshotResult{}, err
	}
	return writeSnapshotResult(resp), nil
}

// Stats запрашивает метрики датасета.
func (c *Client) Stats(ctx context.Context) (ports.Stats, error) {
	ctx, cancel := bounded(ctx, statsTimeout)
	defer cancel()
	resp, err := c.rpc.Stats(ctx, &corev1.StatsRequest{})
	if err = c.check(err); err != nil {
		return ports.Stats{}, err
	}
	return stats(resp), nil
}
