package coregrpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/ports"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// fakeConn отвечает на унарные вызовы без сети ошибкой err или ответом reply:
// так проверяются любые коды gRPC и ответы не по протоколу, чего не умеет
// двойник ядра.
type fakeConn struct {
	err      error
	reply    proto.Message
	deadline time.Duration // срок контекста последнего вызова; 0, если срока нет
}

func (f *fakeConn) Invoke(ctx context.Context, _ string, _, reply any, _ ...grpc.CallOption) error {
	f.deadline = 0
	if dl, ok := ctx.Deadline(); ok {
		f.deadline = time.Until(dl)
	}
	if f.err != nil {
		return f.err
	}
	if f.reply != nil {
		proto.Merge(reply.(proto.Message), f.reply)
	}
	return nil
}

func (f *fakeConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("streams are not supported by fakeConn")
}

func TestCheckTranslatesErrors(t *testing.T) {
	cases := []struct {
		name         string
		err          error
		notInit      bool
		rejected     bool
		unavailable  bool
		observerCall bool
		up           bool
	}{
		{name: "успех", observerCall: true, up: true},
		{name: "ядро недоступно", err: status.Error(codes.Unavailable, "connection refused"), unavailable: true, observerCall: true},
		{name: "истёк срок", err: status.Error(codes.DeadlineExceeded, "deadline"), unavailable: true, observerCall: true},
		{name: "вызов отменён вызывающим", err: status.Error(codes.Canceled, "canceled"), unavailable: true},
		{name: "ядро отвергло вызов", err: status.Error(codes.InvalidArgument, "bad row"), rejected: true, observerCall: true, up: true},
		{name: "ядро без состояния", err: status.Error(codes.FailedPrecondition, "call Init"), notInit: true, observerCall: true, up: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn := &fakeConn{err: c.err, reply: &corev1.StateResponse{}}
			cl := New(conn)
			var calls int
			var last bool
			cl.OnState(func(up bool) { calls++; last = up })
			_, err := cl.State(t.Context(), 30000101)
			if (err == nil) != (c.err == nil) {
				t.Fatalf("ошибка %v", err)
			}
			if got := errors.Is(err, ports.ErrNotInitialized); got != c.notInit {
				t.Errorf("ErrNotInitialized %v, ожидалось %v: %v", got, c.notInit, err)
			}
			if c.err != nil && !ports.IsCoreError(err) {
				t.Errorf("ошибка не опознаётся как отказ ядра: %v", err)
			}
			if got := ports.IsCoreRejected(err); got != c.rejected {
				t.Errorf("IsCoreRejected %v, ожидалось %v: %v", got, c.rejected, err)
			}
			if (calls > 0) != c.observerCall || (calls > 0 && last != c.up) {
				t.Errorf("наблюдатель: вызовов %d, последнее %v; ожидалось вызов %v, up %v", calls, last, c.observerCall, c.up)
			}
		})
	}
}

// FAILED_PRECONDITION на Init это отказ доступного ядра, а не потеря состояния.
func TestInitFailedPreconditionIsRejection(t *testing.T) {
	cl := New(&fakeConn{err: status.Error(codes.FailedPrecondition, "core is initialized with another catalog")})
	var last *bool
	cl.OnState(func(up bool) { last = &up })
	_, err := cl.Init(t.Context())
	if errors.Is(err, ports.ErrNotInitialized) {
		t.Errorf("Init с другим каталогом не должен давать ErrNotInitialized: %v", err)
	}
	if !ports.IsCoreError(err) || !ports.IsCoreRejected(err) {
		t.Errorf("Init с другим каталогом это отказ ядра с Rejected: %v", err)
	}
	if last == nil || !*last {
		t.Error("ядро ответило на Init, наблюдатель должен получить up")
	}
}

// Вызовы без срока получают предельный срок, более короткий срок не продлевается.
func TestCallsHaveDeadline(t *testing.T) {
	conn := &fakeConn{}
	cl := New(conn)
	calls := map[string]struct {
		call  func(ctx context.Context) error
		reply proto.Message
		limit time.Duration
	}{
		"Lookup": {func(ctx context.Context) error { _, err := cl.Lookup(ctx, nil, nil); return err }, &corev1.LookupResponse{}, readTimeout},
		"State":  {func(ctx context.Context) error { _, err := cl.State(ctx, 1); return err }, &corev1.StateResponse{}, readTimeout},
		"Apply":  {func(ctx context.Context) error { _, err := cl.Apply(ctx, nil, nil); return err }, &corev1.ApplyResponse{}, applyTimeout},
		"Stats":  {func(ctx context.Context) error { _, err := cl.Stats(ctx); return err }, &corev1.StatsResponse{}, statsTimeout},
	}
	for name, c := range calls {
		conn.reply = c.reply
		if err := c.call(context.Background()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if conn.deadline <= 0 || conn.deadline > c.limit {
			t.Errorf("%s без срока: срок вызова %v, ожидалось до %v", name, conn.deadline, c.limit)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		if err := c.call(ctx); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		cancel()
		if conn.deadline > 10*time.Millisecond {
			t.Errorf("%s: срок вызывающего 10 мс продлён до %v", name, conn.deadline)
		}
	}
}

func lookupOK(t *testing.T, cl *Client, conn *fakeConn, resp *corev1.LookupResponse, n int, keys []int) error {
	t.Helper()
	conn.reply = resp
	_, err := cl.Lookup(t.Context(), make([]int64, n), keys)
	return err
}

func col(c any) *corev1.Column {
	switch v := c.(type) {
	case *corev1.DictColumn:
		return &corev1.Column{Enc: &corev1.Column_Dict{Dict: v}}
	case *corev1.NumColumn:
		return &corev1.Column{Enc: &corev1.Column_Num{Num: v}}
	case *corev1.SparseColumn:
		return &corev1.Column{Enc: &corev1.Column_Sparse{Sparse: v}}
	}
	return &corev1.Column{}
}

// Ответ не по протоколу становится отказом с ErrProtocolViolation.
func TestProtocolViolations(t *testing.T) {
	country, _ := catalog.Index("country")
	items, _ := catalog.Index("items_in_pack")
	cert, _ := catalog.Index("certificate_code")
	keys := []int{country, items, cert}
	// Три артикула, второй не найден.
	valid := func() *corev1.LookupResponse {
		return &corev1.LookupResponse{NotFound: []uint32{1}, Columns: []*corev1.Column{
			col(&corev1.DictColumn{Dict: []string{"Китай"}, Idx: []int32{0, -1, -2}}),
			col(&corev1.NumColumn{Val: []float64{4, 0, 0}, Valid: []bool{true, false, false}, Unparsed: []uint32{2}}),
			col(&corev1.SparseColumn{Present: []uint32{0}, Value: []string{"RU-1"}, Unparsed: []uint32{2}}),
		}}
	}
	conn := &fakeConn{}
	cl := New(conn)
	if err := lookupOK(t, cl, conn, valid(), 3, keys); err != nil {
		t.Fatalf("ответ по протоколу отвергнут: %v", err)
	}

	lookups := map[string]func(r *corev1.LookupResponse){
		"колонок меньше ключей": func(r *corev1.LookupResponse) { r.Columns = r.Columns[:2] },
		"колонка без кодировки": func(r *corev1.LookupResponse) { r.Columns[1] = &corev1.Column{} },
		"кодировка не из каталога": func(r *corev1.LookupResponse) {
			r.Columns[0] = col(&corev1.NumColumn{Val: make([]float64, 3), Valid: make([]bool, 3)})
		},
		"not_found не возрастает":         func(r *corev1.LookupResponse) { r.NotFound = []uint32{1, 1} },
		"not_found вне запроса":           func(r *corev1.LookupResponse) { r.NotFound = []uint32{3} },
		"dict: idx короче":                func(r *corev1.LookupResponse) { r.Columns[0].GetDict().Idx = []int32{0, -1} },
		"dict: idx вне словаря":           func(r *corev1.LookupResponse) { r.Columns[0].GetDict().Idx[0] = 1 },
		"dict: значение у ненайденного":   func(r *corev1.LookupResponse) { r.Columns[0].GetDict().Idx[1] = 0 },
		"num: valid короче":               func(r *corev1.LookupResponse) { r.Columns[1].GetNum().Valid = []bool{true} },
		"num: valid у ненайденного":       func(r *corev1.LookupResponse) { r.Columns[1].GetNum().Valid[1] = true },
		"num: valid на позиции UNPARSED":  func(r *corev1.LookupResponse) { r.Columns[1].GetNum().Valid[2] = true },
		"num: unparsed у ненайденного":    func(r *corev1.LookupResponse) { r.Columns[1].GetNum().Unparsed = []uint32{1, 2} },
		"sparse: value не той длины":      func(r *corev1.LookupResponse) { r.Columns[2].GetSparse().Value = nil },
		"sparse: позиция в обоих списках": func(r *corev1.LookupResponse) { r.Columns[2].GetSparse().Unparsed = []uint32{0, 2} },
		"sparse: present у ненайденного": func(r *corev1.LookupResponse) {
			r.Columns[2].GetSparse().Present = []uint32{0, 1}
			r.Columns[2].GetSparse().Value = []string{"a", "b"}
		},
		"sparse: present не возрастает": func(r *corev1.LookupResponse) {
			r.Columns[2].GetSparse().Present = []uint32{2, 0}
			r.Columns[2].GetSparse().Value = []string{"a", "b"}
		},
	}
	for name, spoil := range lookups {
		r := valid()
		spoil(r)
		err := lookupOK(t, cl, conn, r, 3, keys)
		if !errors.Is(err, ports.ErrProtocolViolation) || !ports.IsCoreRejected(err) {
			t.Errorf("Lookup, %s: ожидался отказ ядра с ErrProtocolViolation, получено %v", name, err)
		}
	}

	cells := func(n int) []*corev1.Cell {
		out := make([]*corev1.Cell, n)
		for i := range out {
			out[i] = &corev1.Cell{}
		}
		return out
	}
	others := map[string]struct {
		reply proto.Message
		call  func() error
	}{
		"Apply: решение UNSPECIFIED": {&corev1.ApplyResponse{Results: []corev1.Decision{corev1.Decision_DECISION_UNSPECIFIED}, KnownVersions: []int64{0}},
			func() error {
				_, err := cl.Apply(t.Context(), []*catalog.Row{{Article: 1, Deleted: true}}, nil)
				return err
			}},
		"Apply: решений меньше строк": {&corev1.ApplyResponse{},
			func() error {
				_, err := cl.Apply(t.Context(), []*catalog.Row{{Article: 1, Deleted: true}}, nil)
				return err
			}},
		"LoadSnapshot: попытка UNSPECIFIED": {&corev1.LoadSnapshotResponse{Result: corev1.LoadResult_LOAD_RESULT_NONE, Attempts: []*corev1.LoadAttempt{{}}},
			func() error { _, err := cl.LoadSnapshot(t.Context()); return err }},
		"LoadSnapshot: result UNSPECIFIED": {&corev1.LoadSnapshotResponse{},
			func() error { _, err := cl.LoadSnapshot(t.Context()); return err }},
		"State: ячеек меньше ключей": {&corev1.StateResponse{Found: true, Source: corev1.Source_SOURCE_BASE, Cells: cells(catalog.Len() - 1)},
			func() error { _, err := cl.State(t.Context(), 1); return err }},
		"State: source UNSPECIFIED": {&corev1.StateResponse{Found: true, Cells: cells(catalog.Len())},
			func() error { _, err := cl.State(t.Context(), 1); return err }},
		"State: неизвестный статус": {&corev1.StateResponse{Found: true, Source: corev1.Source_SOURCE_BASE, Cells: append(cells(catalog.Len()-1), &corev1.Cell{Status: 7})},
			func() error { _, err := cl.State(t.Context(), 1); return err }},
	}
	for name, c := range others {
		conn.reply = c.reply
		if err := c.call(); !errors.Is(err, ports.ErrProtocolViolation) || !ports.IsCoreRejected(err) {
			t.Errorf("%s: ожидался отказ ядра с ErrProtocolViolation, получено %v", name, err)
		}
	}

	// Ненайденный артикул без ячеек протоколу не противоречит.
	conn.reply = &corev1.StateResponse{}
	if st, err := cl.State(t.Context(), 1); err != nil || st.Found {
		t.Errorf("State ненайденного артикула: %+v, %v", st, err)
	}
}
