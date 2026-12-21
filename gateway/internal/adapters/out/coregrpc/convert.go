package coregrpc

import (
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"

	"example.com/card-attrs/gateway/internal/domain/apply"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/ports"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Перевод типов шлюза в сообщения протокола и обратно. Срезы ответа переходят
// в типы портов без копирования. На ответ, нарушающий протокол, перевод
// возвращает ports.ProtocolError.

// Перечисления переводятся по именам значений в core.proto: тип ключа int
// это KEY_TYPE_INT, исход попытки crc_mismatch это ATTEMPT_RESULT_CRC_MISMATCH.
func initRequest(keys []catalog.Key) *corev1.InitRequest {
	req := &corev1.InitRequest{Keys: make([]*corev1.Key, len(keys))}
	for i, k := range keys {
		req.Keys[i] = &corev1.Key{
			Name:     k.Name,
			Type:     corev1.KeyType(corev1.KeyType_value["KEY_TYPE_"+strings.ToUpper(string(k.Type))]),
			Encoding: corev1.Encoding(corev1.Encoding_value["ENCODING_"+strings.ToUpper(string(k.Encoding))]),
		}
	}
	return req
}

// enumName возвращает имя значения без префикса в нижнем регистре, пустое
// для UNSPECIFIED и для номера, которого нет в core.proto.
func enumName(e protoreflect.Enum, prefix string) string {
	v := e.Descriptor().Values().ByNumber(e.Number())
	if v == nil || e.Number() == 0 {
		return ""
	}
	return strings.ToLower(strings.TrimPrefix(string(v.Name()), prefix))
}

// rowToProto переводит строку после нормализации в сообщение протокола.
func rowToProto(r *catalog.Row) *corev1.Row {
	out := &corev1.Row{Article: r.Article, Version: r.Version, UpdatedAtUnixNano: r.UpdatedAt, Deleted: r.Deleted}
	if r.Deleted {
		return out
	}
	out.Cells = make([]*corev1.Cell, len(r.Cells))
	for i, cell := range r.Cells {
		out.Cells[i] = &corev1.Cell{Status: corev1.CellStatus(cell.Status), StrValue: cell.Str, IntValue: cell.Int, FloatValue: cell.Float}
	}
	return out
}

// offsets переводит offsets протокола в номера партиций шлюза.
func offsets(in map[int32]int64) map[int]int64 {
	out := make(map[int]int64, len(in))
	for p, off := range in {
		out[int(p)] = off
	}
	return out
}

func initResult(r *corev1.InitResponse) ports.InitResult {
	return ports.InitResult{
		SchemaHash: r.GetSchemaHash(), Loaded: r.GetLoaded(), Offsets: offsets(r.GetOffsets()),
		SnapshotVersion: r.GetSnapshotVersion(), SnapshotAt: time.UnixMilli(r.GetSnapshotUnixMs()),
	}
}

func loadSnapshotResult(r *corev1.LoadSnapshotResponse) (ports.LoadSnapshotResult, error) {
	switch r.GetResult() {
	case corev1.LoadResult_LOAD_RESULT_OK, corev1.LoadResult_LOAD_RESULT_NONE:
	default:
		return ports.LoadSnapshotResult{}, ports.ProtocolError("LoadSnapshot: result %s", r.GetResult())
	}
	out := ports.LoadSnapshotResult{
		Loaded: r.GetResult() == corev1.LoadResult_LOAD_RESULT_OK, Version: r.GetVersion(), Rows: r.GetRows(),
		CreatedAt: time.UnixMilli(r.GetCreatedUnixMs()), Offsets: offsets(r.GetOffsets()), Error: r.GetError(),
	}
	for i, at := range r.GetAttempts() {
		res := ports.AttemptResult(enumName(at.GetResult(), "ATTEMPT_RESULT_"))
		if res == "" {
			return ports.LoadSnapshotResult{}, ports.ProtocolError("LoadSnapshot: attempts[%d].result %s", i, at.GetResult())
		}
		out.Attempts = append(out.Attempts, ports.LoadAttempt{
			Version: at.GetVersion(), Result: res, Duration: time.Duration(at.GetDurationUs()) * time.Microsecond,
		})
	}
	return out, nil
}

// lookupResult переводит колонки ответа на запрос из n артикулов и проверяет
// их форму по core.proto. Без проверки клиент получил бы колонку не той
// длины, а batch_cells_total посчитал бы отрицательное число ABSENT.
func lookupResult(r *corev1.LookupResponse, n int, keys []int) (ports.LookupResult, error) {
	fail := ports.ProtocolError
	notFound := r.GetNotFound()
	if !ascending(notFound, n) {
		return ports.LookupResult{}, fail("Lookup: not_found %v is not ascending within %d articles", notFound, n)
	}
	if len(r.GetColumns()) != len(keys) {
		return ports.LookupResult{}, fail("Lookup: %d columns for %d keys", len(r.GetColumns()), len(keys))
	}
	missing := make([]bool, n)
	for _, p := range notFound {
		missing[p] = true
	}
	out := ports.LookupResult{NotFound: notFound, Columns: make([]ports.Column, len(keys))}
	for i, c := range r.GetColumns() {
		key := catalog.Keys()[keys[i]]
		var err error
		switch enc := c.GetEnc().(type) {
		case *corev1.Column_Dict:
			if key.Encoding == catalog.EncDict {
				out.Columns[i].Dict = &ports.DictColumn{Dict: enc.Dict.GetDict(), Idx: enc.Dict.GetIdx()}
				err = checkDict(out.Columns[i].Dict, n, missing)
			}
		case *corev1.Column_Num:
			if key.Encoding == catalog.EncNum {
				out.Columns[i].Num = &ports.NumColumn{Val: enc.Num.GetVal(), Valid: enc.Num.GetValid(), Unparsed: enc.Num.GetUnparsed()}
				err = checkNum(out.Columns[i].Num, n, missing)
			}
		case *corev1.Column_Sparse:
			if key.Encoding == catalog.EncSparse {
				out.Columns[i].Sparse = &ports.SparseColumn{Present: enc.Sparse.GetPresent(), Value: enc.Sparse.GetValue(), Unparsed: enc.Sparse.GetUnparsed()}
				err = checkSparse(out.Columns[i].Sparse, n, missing)
			}
		}
		if err == nil && out.Columns[i] == (ports.Column{}) {
			err = fmt.Errorf("column is not %s", key.Encoding)
		}
		if err != nil {
			return ports.LookupResult{}, fail("Lookup: key %s: %v", key.Name, err)
		}
	}
	return out, nil
}

// ascending сообщает, что позиции возрастают и меньше n.
func ascending(ps []uint32, n int) bool {
	for i, p := range ps {
		if int(p) >= n || (i > 0 && ps[i-1] >= p) {
			return false
		}
	}
	return true
}

// checkPositions проверяет, что позиции возрастают внутри запроса и не
// указывают на ненайденные артикулы.
func checkPositions(name string, ps []uint32, n int, missing []bool) error {
	if !ascending(ps, n) {
		return fmt.Errorf("%s %v is not ascending within %d articles", name, ps, n)
	}
	for _, p := range ps {
		if missing[p] {
			return fmt.Errorf("%s has position %d of an article from not_found", name, p)
		}
	}
	return nil
}

func checkDict(c *ports.DictColumn, n int, missing []bool) error {
	if len(c.Idx) != n {
		return fmt.Errorf("dict: %d idx for %d articles", len(c.Idx), n)
	}
	for p, i := range c.Idx {
		switch {
		case i < -2 || int(i) >= len(c.Dict):
			return fmt.Errorf("dict: idx[%d] = %d outside [-2, %d)", p, i, len(c.Dict))
		case missing[p] && i != -1:
			return fmt.Errorf("dict: idx[%d] = %d for an article from not_found, want -1", p, i)
		}
	}
	return nil
}

func checkNum(c *ports.NumColumn, n int, missing []bool) error {
	if len(c.Val) != n || len(c.Valid) != n {
		return fmt.Errorf("num: %d val and %d valid for %d articles", len(c.Val), len(c.Valid), n)
	}
	if err := checkPositions("num: unparsed", c.Unparsed, n, missing); err != nil {
		return err
	}
	for _, p := range c.Unparsed {
		if c.Valid[p] {
			return fmt.Errorf("num: valid[%d] is true at an UNPARSED position", p)
		}
	}
	for p, ok := range c.Valid {
		if ok && missing[p] {
			return fmt.Errorf("num: valid[%d] is true for an article from not_found", p)
		}
	}
	return nil
}

func checkSparse(c *ports.SparseColumn, n int, missing []bool) error {
	if len(c.Value) != len(c.Present) {
		return fmt.Errorf("sparse: %d values for %d present positions", len(c.Value), len(c.Present))
	}
	if err := checkPositions("sparse: present", c.Present, n, missing); err != nil {
		return err
	}
	if err := checkPositions("sparse: unparsed", c.Unparsed, n, missing); err != nil {
		return err
	}
	for i, j := 0, 0; i < len(c.Present) && j < len(c.Unparsed); {
		switch {
		case c.Present[i] == c.Unparsed[j]:
			return fmt.Errorf("sparse: position %d is both present and unparsed", c.Present[i])
		case c.Present[i] < c.Unparsed[j]:
			i++
		default:
			j++
		}
	}
	return nil
}

// stateResult переводит и проверяет строку артикула.
func stateResult(r *corev1.StateResponse) (ports.StateResult, error) {
	out := ports.StateResult{Found: r.GetFound(), Version: r.GetVersion(), UpdatedAt: time.Unix(0, r.GetUpdatedAtUnixNano())}
	if !out.Found {
		return out, nil
	}
	if out.Source = ports.Source(enumName(r.GetSource(), "SOURCE_")); out.Source == "" {
		return ports.StateResult{}, ports.ProtocolError("State: source %s", r.GetSource())
	}
	if len(r.GetCells()) != catalog.Len() {
		return ports.StateResult{}, ports.ProtocolError("State: %d cells for %d keys", len(r.GetCells()), catalog.Len())
	}
	out.Cells = make([]catalog.Cell, len(r.GetCells()))
	for i, c := range r.GetCells() {
		st := catalog.Status(c.GetStatus())
		if st != catalog.Absent && st != catalog.Present && st != catalog.Unparsed {
			return ports.StateResult{}, ports.ProtocolError("State: cell %d: status %s", i, c.GetStatus())
		}
		out.Cells[i] = catalog.Cell{Status: st, Int: c.GetIntValue(), Float: c.GetFloatValue(), Str: c.GetStrValue()}
	}
	return out, nil
}

// applyResult переводит решения ядра по rows строкам микробатча.
func applyResult(r *corev1.ApplyResponse, rows int) (ports.ApplyResult, error) {
	if len(r.GetResults()) != rows || len(r.GetKnownVersions()) != rows {
		return ports.ApplyResult{}, ports.ProtocolError("Apply: %d results and %d known_versions for %d rows",
			len(r.GetResults()), len(r.GetKnownVersions()), rows)
	}
	out := ports.ApplyResult{
		Results: make([]apply.Result, rows), KnownVersions: r.GetKnownVersions(),
		Applied: r.GetApplied(), Rows: r.GetRows(), OverlayRows: r.GetOverlayRows(),
	}
	for i, d := range r.GetResults() {
		if out.Results[i] = apply.Result(enumName(d, "DECISION_")); out.Results[i] == "" {
			return ports.ApplyResult{}, ports.ProtocolError("Apply: results[%d] = %s", i, d)
		}
	}
	return out, nil
}

func writeSnapshotResult(r *corev1.WriteSnapshotResponse) ports.WriteSnapshotResult {
	return ports.WriteSnapshotResult{
		Version: r.GetVersion(), Rows: r.GetRows(), Files: int64(r.GetFiles()), Offsets: offsets(r.GetOffsets()),
		Duration: time.Duration(r.GetDurationUs()) * time.Microsecond, Rebased: r.GetRebased(),
		DatasetRows: r.GetDatasetRows(), OverlayRows: r.GetOverlayRows(),
	}
}

func stats(r *corev1.StatsResponse) ports.Stats {
	out := ports.Stats{
		Ready: r.GetReady(), DatasetRows: r.GetDatasetRows(), OverlayRows: r.GetOverlayRows(), BaseRows: r.GetBaseRows(),
		ViewSwapsTotal: r.GetViewSwapsTotal(), Offsets: offsets(r.GetOffsets()),
		ColumnBytes: make([]ports.ColumnBytes, len(r.GetColumnBytes())),
	}
	for i, cb := range r.GetColumnBytes() {
		out.ColumnBytes[i] = ports.ColumnBytes{Column: cb.GetColumn(), Bytes: cb.GetBytes()}
	}
	return out
}
