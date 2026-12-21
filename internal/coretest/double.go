package coretest

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Двойник ядра: данные в картах Go под одним мьютексом. Он повторяет
// наблюдаемое поведение core.proto, но не раскладку; снапшот это JSON строк
// на партицию и manifest.json по контракту, раздел 7. Каталог, строки и
// ячейки он не проверяет: их присылает шлюз.

// schemaHashRule даёт префикс "format=1" правила schema_hash из core.proto.
const schemaHashRule = 1

const manifestName = "manifest.json"

// Ячейки row хранятся сообщениями протокола как есть: двойнику не нужна своя раскладка.
type row struct {
	Article   int64          `json:"article"`
	Version   int64          `json:"version"`
	UpdatedAt int64          `json:"updated_at"`
	Deleted   bool           `json:"deleted,omitempty"`
	Cells     []*corev1.Cell `json:"cells,omitempty"`
}

type double struct {
	corev1.UnimplementedCoreServer

	dir        string
	partitions int
	keep       int

	mu       sync.Mutex
	keys     []*corev1.Key // nil до Init
	hash     string
	loaded   bool
	base     map[int64]*row
	overlay  map[int64]*row
	offsets  map[int32]int64
	swaps    uint64
	snapVer  int64
	snapUnix int64
}

func newDouble(dir string, partitions, keep int) *double {
	return &double{dir: dir, partitions: partitions, keep: keep, base: map[int64]*row{}, overlay: map[int64]*row{}, offsets: map[int32]int64{}}
}

var errNotInitialized = status.Error(codes.FailedPrecondition, "core is not initialized: call Init")

// schemaHash считает хэш схемы по правилу core.proto.
func schemaHash(keys []*corev1.Key) string {
	var b strings.Builder
	fmt.Fprintf(&b, "format=%d", schemaHashRule)
	for _, k := range keys {
		typ, enc := strings.TrimPrefix(k.GetType().String(), "KEY_TYPE_"), strings.TrimPrefix(k.GetEncoding().String(), "ENCODING_")
		fmt.Fprintf(&b, ";%s:%s:%s", k.GetName(), strings.ToLower(typ), strings.ToLower(enc))
	}
	return crc([]byte(b.String()))
}

func crc(data []byte) string { return fmt.Sprintf("%08x", crc32.ChecksumIEEE(data)) }

// find ищет строку: overlay, затем база; удалённые строки тоже находятся.
func (d *double) find(article int64) (*row, bool) {
	if r, ok := d.overlay[article]; ok {
		return r, true
	}
	r, ok := d.base[article]
	return r, ok
}

func (d *double) live() int64 {
	n := int64(0)
	for a, r := range d.base {
		if _, shadow := d.overlay[a]; !shadow && !r.Deleted {
			n++
		}
	}
	for _, r := range d.overlay {
		if !r.Deleted {
			n++
		}
	}
	return n
}

// decide решает судьбу строки по версии (контракт, раздел 3).
func decide(known int64, exists bool, incoming int64) corev1.Decision {
	switch {
	case !exists || incoming > known:
		return corev1.Decision_DECISION_APPLIED
	case incoming == known:
		return corev1.Decision_DECISION_DUPLICATE
	default:
		return corev1.Decision_DECISION_STALE
	}
}

func rowFromProto(in *corev1.Row) *row {
	return &row{Article: in.GetArticle(), Version: in.GetVersion(), UpdatedAt: in.GetUpdatedAtUnixNano(), Deleted: in.GetDeleted(), Cells: in.GetCells()}
}

func (d *double) Init(_ context.Context, req *corev1.InitRequest) (*corev1.InitResponse, error) {
	hash := schemaHash(req.GetKeys())
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		d.keys, d.hash = req.GetKeys(), hash
	} else if d.hash != hash {
		return nil, status.Errorf(codes.FailedPrecondition, "core is initialized with another catalog: schema_hash %s, requested %s", d.hash, hash)
	}
	resp := &corev1.InitResponse{SchemaHash: hash, Loaded: d.loaded}
	if d.loaded {
		resp.Offsets = maps.Clone(d.offsets)
		resp.SnapshotVersion, resp.SnapshotUnixMs = d.snapVer, d.snapUnix
	}
	return resp, nil
}

func (d *double) Bootstrap(stream corev1.Core_BootstrapServer) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		return errNotInitialized
	}
	start := time.Now()
	resp := &corev1.BootstrapResponse{}
	rows := map[int64]*row{}
	pos := uint32(0)
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		for _, pr := range chunk.GetRows() {
			r := rowFromProto(pr)
			if prev, ok := rows[r.Article]; ok && r.Version <= prev.Version { // проигрыш по версии, как в decide
				resp.Rejected = append(resp.Rejected, pos)
			} else {
				rows[r.Article] = r
				resp.Applied++
			}
			pos++
		}
	}
	d.base, d.overlay, d.offsets, d.loaded = rows, map[int64]*row{}, map[int32]int64{}, true
	d.swaps++
	resp.Rows = d.live()
	resp.DurationUs = time.Since(start).Microseconds()
	return stream.SendAndClose(resp)
}

func (d *double) Lookup(_ context.Context, req *corev1.LookupRequest) (*corev1.LookupResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		return nil, errNotInitialized
	}
	for _, k := range req.GetKeys() {
		if int(k) >= len(d.keys) {
			return nil, status.Errorf(codes.InvalidArgument, "key index %d is out of catalog of %d keys", k, len(d.keys))
		}
	}
	arts := req.GetArticles()
	rows := make([]*row, len(arts))
	resp := &corev1.LookupResponse{NotFound: []uint32{}}
	for p, a := range arts {
		if r, ok := d.find(a); ok && !r.Deleted {
			rows[p] = r
		} else {
			resp.NotFound = append(resp.NotFound, uint32(p))
		}
	}
	for _, k := range req.GetKeys() {
		resp.Columns = append(resp.Columns, encodeColumn(d.keys[k], int(k), rows))
	}
	return resp, nil
}

// encodeColumn кодирует колонку (контракт, раздел 2); rows[p] nil для
// ненайденного артикула.
func encodeColumn(k *corev1.Key, col int, rows []*row) *corev1.Column {
	cell := func(p int) *corev1.Cell {
		if rows[p] == nil {
			return nil
		}
		return rows[p].Cells[col]
	}
	switch k.GetEncoding() {
	case corev1.Encoding_ENCODING_DICT:
		out := &corev1.DictColumn{Dict: []string{}, Idx: make([]int32, len(rows))}
		index := map[string]int32{}
		for p := range rows {
			c := cell(p)
			switch {
			case c == nil || c.GetStatus() == corev1.CellStatus_CELL_STATUS_ABSENT:
				out.Idx[p] = -1
			case c.GetStatus() == corev1.CellStatus_CELL_STATUS_UNPARSED:
				out.Idx[p] = -2
			default:
				i, ok := index[c.GetStrValue()]
				if !ok {
					i = int32(len(out.Dict))
					out.Dict = append(out.Dict, c.GetStrValue())
					index[c.GetStrValue()] = i
				}
				out.Idx[p] = i
			}
		}
		return &corev1.Column{Enc: &corev1.Column_Dict{Dict: out}}
	case corev1.Encoding_ENCODING_SPARSE:
		out := &corev1.SparseColumn{Present: []uint32{}, Value: []string{}, Unparsed: []uint32{}}
		for p := range rows {
			c := cell(p)
			switch {
			case c == nil:
			case c.GetStatus() == corev1.CellStatus_CELL_STATUS_PRESENT:
				out.Present = append(out.Present, uint32(p))
				out.Value = append(out.Value, c.GetStrValue())
			case c.GetStatus() == corev1.CellStatus_CELL_STATUS_UNPARSED:
				out.Unparsed = append(out.Unparsed, uint32(p))
			}
		}
		return &corev1.Column{Enc: &corev1.Column_Sparse{Sparse: out}}
	default:
		out := &corev1.NumColumn{Val: make([]float64, len(rows)), Valid: make([]bool, len(rows)), Unparsed: []uint32{}}
		for p := range rows {
			c := cell(p)
			switch {
			case c == nil:
			case c.GetStatus() == corev1.CellStatus_CELL_STATUS_UNPARSED:
				out.Unparsed = append(out.Unparsed, uint32(p))
			case c.GetStatus() == corev1.CellStatus_CELL_STATUS_PRESENT:
				out.Valid[p] = true
				if k.GetType() == corev1.KeyType_KEY_TYPE_INT {
					out.Val[p] = float64(c.GetIntValue())
				} else {
					out.Val[p] = c.GetFloatValue()
				}
			}
		}
		return &corev1.Column{Enc: &corev1.Column_Num{Num: out}}
	}
}

func (d *double) State(_ context.Context, req *corev1.StateRequest) (*corev1.StateResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		return nil, errNotInitialized
	}
	r, ok := d.find(req.GetArticle())
	if !ok || r.Deleted {
		return &corev1.StateResponse{}, nil
	}
	resp := &corev1.StateResponse{Found: true, Version: r.Version, UpdatedAtUnixNano: r.UpdatedAt, Source: corev1.Source_SOURCE_BASE, Cells: r.Cells}
	if _, ok := d.overlay[r.Article]; ok {
		resp.Source = corev1.Source_SOURCE_OVERLAY
	}
	return resp, nil
}

func (d *double) Apply(_ context.Context, req *corev1.ApplyRequest) (*corev1.ApplyResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		return nil, errNotInitialized
	}
	in := req.GetRows()
	resp := &corev1.ApplyResponse{Results: make([]corev1.Decision, len(in)), KnownVersions: make([]int64, len(in))}
	pending := map[int64]*row{}
	for i, pr := range in {
		r := rowFromProto(pr)
		var known int64
		prev, exists := pending[r.Article]
		if !exists {
			prev, exists = d.find(r.Article)
		}
		if exists {
			known = prev.Version
		}
		res := decide(known, exists, r.Version)
		resp.Results[i], resp.KnownVersions[i] = res, known
		if res == corev1.Decision_DECISION_APPLIED {
			pending[r.Article] = r
			resp.Applied++
		}
	}
	// Под тем же мьютексом, что и чтение: читатель видит вызов целиком или никак.
	maps.Copy(d.overlay, pending)
	maps.Copy(d.offsets, req.GetOffsets())
	d.swaps++
	resp.Rows, resp.OverlayRows = d.live(), int64(len(d.overlay))
	return resp, nil
}

func (d *double) Stats(context.Context, *corev1.StatsRequest) (*corev1.StatsResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	resp := &corev1.StatsResponse{ViewSwapsTotal: d.swaps, SnapshotVersion: d.snapVer, SnapshotUnixMs: d.snapUnix}
	if d.keys == nil {
		return resp, nil
	}
	resp.Ready = d.loaded
	resp.DatasetRows, resp.OverlayRows, resp.BaseRows = d.live(), int64(len(d.overlay)), int64(len(d.base))
	resp.Offsets = maps.Clone(d.offsets)
	if d.loaded {
		resp.ColumnBytes = d.columnBytes()
	}
	return resp, nil
}

// columnBytes оценивает объём базы в колоночной раскладке ADR-0001, чтобы
// dataset_bytes был правдоподобным, а не памятью карт двойника: код словаря
// 2 байта, int 4, float и позиция со смещением в разреженной колонке 8.
func (d *double) columnBytes() []*corev1.ColumnBytes {
	n := int64(len(d.base))
	out := []*corev1.ColumnBytes{
		{Column: "index", Bytes: 8 * n}, {Column: "version", Bytes: 8 * n}, {Column: "updated_at", Bytes: 8 * n},
		{Column: "deleted", Bytes: (n + 7) / 8}, {Column: "status", Bytes: int64(len(d.keys)) * ((n + 3) / 4)},
	}
	for _, k := range d.keys {
		size := int64(8)
		switch {
		case k.GetType() == corev1.KeyType_KEY_TYPE_INT:
			size = 4
		case k.GetEncoding() == corev1.Encoding_ENCODING_DICT:
			size = 2
		}
		out = append(out, &corev1.ColumnBytes{Column: k.GetName(), Bytes: size * n})
	}
	return out
}

// WriteSnapshot и LoadSnapshot: файл партиции хранит строки в JSON.

type manifestFile struct {
	Name  string `json:"name"`
	CRC32 string `json:"crc32"`
	Rows  int    `json:"rows"`
}

type manifest struct {
	Version      int64            `json:"version"`
	SchemaHash   string           `json:"schema_hash"`
	CreatedAt    string           `json:"created_at"`
	KafkaOffsets map[string]int64 `json:"kafka_offsets"`
	Files        []manifestFile   `json:"files"`
}

func partition(article int64, partitions int) int {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(article))
	h := fnv.New64a()
	h.Write(buf[:])
	return int(h.Sum64() % uint64(partitions))
}

// versions перечисляет каталоги версий по убыванию: все и с манифестом.
func (d *double) versions() (all, committed []int64, err error) {
	entries, err := os.ReadDir(d.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	for _, e := range entries {
		v, perr := strconv.ParseInt(e.Name(), 10, 64)
		if !e.IsDir() || perr != nil || v < 1 || strconv.FormatInt(v, 10) != e.Name() {
			continue
		}
		all = append(all, v)
		if _, serr := os.Stat(filepath.Join(d.dir, e.Name(), manifestName)); serr == nil {
			committed = append(committed, v)
		}
	}
	desc := func(a, b int64) int { return cmp.Compare(b, a) }
	slices.SortFunc(all, desc)
	slices.SortFunc(committed, desc)
	return all, committed, nil
}

// writeFileSync пишет файл рядом и переименовывает после fsync файла.
func writeFileSync(path string, data []byte) error {
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// WriteSnapshot пишет версию под мьютексом: запись параллельно с Apply
// двойнику не нужна.
func (d *double) WriteSnapshot(_ context.Context, req *corev1.WriteSnapshotRequest) (*corev1.WriteSnapshotResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		return nil, errNotInitialized
	}
	if !d.loaded {
		return nil, status.Error(codes.FailedPrecondition, "dataset is not loaded: call LoadSnapshot or Bootstrap")
	}
	start := time.Now()
	now := time.UnixMilli(req.GetNowUnixMs())
	if req.GetNowUnixMs() == 0 {
		now = time.Now()
	}
	merged := maps.Clone(d.base)
	maps.Copy(merged, d.overlay)
	if err := os.MkdirAll(d.dir, 0o755); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	all, _, err := d.versions()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	version := int64(1)
	if len(all) > 0 {
		version = all[0] + 1
	}
	vdir := filepath.Join(d.dir, strconv.FormatInt(version, 10))
	if err := os.Mkdir(vdir, 0o755); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	parts := make([][]*row, d.partitions)
	for _, r := range merged {
		p := partition(r.Article, d.partitions)
		parts[p] = append(parts[p], r)
	}
	m := manifest{Version: version, SchemaHash: d.hash, KafkaOffsets: map[string]int64{}, Files: []manifestFile{}}
	for p, off := range d.offsets {
		m.KafkaOffsets[strconv.Itoa(int(p))] = off
	}
	rows := 0
	for p, list := range parts {
		slices.SortFunc(list, func(a, b *row) int { return cmp.Compare(a.Article, b.Article) })
		data, err := json.Marshal(list)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		name := fmt.Sprintf("part-%03d.json", p)
		if err := writeFileSync(filepath.Join(vdir, name), data); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		live := 0
		for _, r := range list {
			if !r.Deleted {
				live++
			}
		}
		rows += live
		m.Files = append(m.Files, manifestFile{Name: name, CRC32: crc(data), Rows: live})
	}
	m.CreatedAt = now.UTC().Format(time.RFC3339)
	body, _ := json.MarshalIndent(m, "", "  ")
	if err := writeFileSync(filepath.Join(vdir, manifestName), body); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	d.prune(version)

	rebased := len(d.overlay) > 0
	if rebased {
		d.base, d.overlay = merged, map[int64]*row{}
		d.swaps++
	}
	d.snapVer, d.snapUnix = version, now.UnixMilli()
	return &corev1.WriteSnapshotResponse{
		Version: version, Rows: int64(rows), Files: uint32(d.partitions), Offsets: maps.Clone(d.offsets),
		DurationUs: time.Since(start).Microseconds(), Rebased: rebased, DatasetRows: d.live(), OverlayRows: int64(len(d.overlay)),
	}, nil
}

// prune оставляет keep последних версий с манифестом и удаляет остальные
// каталоги старше текущей версии.
func (d *double) prune(current int64) {
	all, committed, err := d.versions()
	if err != nil {
		return
	}
	kept := committed[:min(d.keep, len(committed))]
	for _, v := range all {
		if v < current && !slices.Contains(kept, v) {
			os.RemoveAll(filepath.Join(d.dir, strconv.FormatInt(v, 10)))
		}
	}
}

func (d *double) LoadSnapshot(context.Context, *corev1.LoadSnapshotRequest) (*corev1.LoadSnapshotResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		return nil, errNotInitialized
	}
	resp := &corev1.LoadSnapshotResponse{Result: corev1.LoadResult_LOAD_RESULT_NONE}
	_, committed, err := d.versions()
	if err != nil {
		resp.Error = err.Error()
		return resp, nil
	}
	for _, v := range committed {
		start := time.Now()
		m, rows, res := d.tryLoad(v)
		resp.Attempts = append(resp.Attempts, &corev1.LoadAttempt{Version: v, Result: res, DurationUs: time.Since(start).Microseconds()})
		if res != corev1.AttemptResult_ATTEMPT_RESULT_OK {
			continue
		}
		offsets := map[int32]int64{}
		for k, off := range m.KafkaOffsets {
			p, _ := strconv.Atoi(k)
			offsets[int32(p)] = off
		}
		at, perr := time.Parse(time.RFC3339, m.CreatedAt)
		if perr != nil {
			at = time.Now()
		}
		d.base, d.overlay, d.offsets, d.loaded = rows, map[int64]*row{}, offsets, true
		d.snapVer, d.snapUnix = v, at.UnixMilli()
		d.swaps++
		resp.Result, resp.Version, resp.Rows, resp.CreatedUnixMs, resp.Offsets = corev1.LoadResult_LOAD_RESULT_OK, v, d.live(), at.UnixMilli(), maps.Clone(offsets)
		return resp, nil
	}
	resp.Attempts = append(resp.Attempts, &corev1.LoadAttempt{Version: 0, Result: corev1.AttemptResult_ATTEMPT_RESULT_MISSING})
	return resp, nil
}

// tryLoad проверяет версию: манифест, файлы и CRC, затем хэш схемы.
func (d *double) tryLoad(v int64) (manifest, map[int64]*row, corev1.AttemptResult) {
	bad := corev1.AttemptResult_ATTEMPT_RESULT_CRC_MISMATCH
	vdir := filepath.Join(d.dir, strconv.FormatInt(v, 10))
	var m manifest
	body, err := os.ReadFile(filepath.Join(vdir, manifestName))
	if err != nil || json.Unmarshal(body, &m) != nil || m.Version != v {
		return m, nil, bad
	}
	files := make([][]byte, len(m.Files))
	for i, f := range m.Files {
		if f.Name == "" || f.Name != filepath.Base(f.Name) {
			return m, nil, bad
		}
		data, err := os.ReadFile(filepath.Join(vdir, f.Name))
		if err != nil || crc(data) != f.CRC32 {
			return m, nil, bad
		}
		files[i] = data
	}
	if m.SchemaHash != d.hash {
		return m, nil, corev1.AttemptResult_ATTEMPT_RESULT_SCHEMA_MISMATCH
	}
	rows := map[int64]*row{}
	for _, data := range files {
		var list []*row
		if err := json.Unmarshal(data, &list); err != nil {
			return m, nil, bad
		}
		for _, r := range list {
			rows[r.Article] = r
		}
	}
	return m, rows, corev1.AttemptResult_ATTEMPT_RESULT_OK
}
