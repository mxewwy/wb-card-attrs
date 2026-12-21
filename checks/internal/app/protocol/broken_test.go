package protocol

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/card-attrs/checks/internal/adapters/localfs"
	"example.com/card-attrs/checks/internal/domain/coremodel"
	"example.com/card-attrs/checks/internal/domain/snapshot"
	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сломанные ядра: сценарий падает с понятным нарушением правила, а не
// паникой и не проходит.

// shortColumnsCore решает Apply по модели, а Lookup отдаёт на одну колонку
// меньше, чем ключей.
type shortColumnsCore struct {
	corev1.CoreClient
	m *coremodel.Model
}

func (c *shortColumnsCore) Apply(_ context.Context, in *corev1.ApplyRequest, _ ...grpc.CallOption) (*corev1.ApplyResponse, error) {
	rows := make([]*dataset.Row, len(in.GetRows()))
	for i, r := range in.GetRows() {
		rows[i] = &dataset.Row{Article: r.GetArticle(), Version: r.GetVersion(), UpdatedAt: r.GetUpdatedAtUnixNano(), Deleted: r.GetDeleted(), Cells: make([]dataset.Cell, dataset.Len())}
		for k, pc := range r.GetCells() {
			rows[i].Cells[k] = dataset.Cell{Status: dataset.Status(pc.GetStatus()), Int: pc.GetIntValue(), Float: pc.GetFloatValue(), Str: pc.GetStrValue()}
		}
	}
	ds, known := c.m.Apply(rows)
	resp := &corev1.ApplyResponse{KnownVersions: known, Rows: int64(c.m.Live())}
	for _, d := range ds {
		resp.Results = append(resp.Results, corev1.Decision(d))
		if d == coremodel.Applied {
			resp.Applied++
		}
	}
	return resp, nil
}

func (c *shortColumnsCore) Lookup(_ context.Context, in *corev1.LookupRequest, _ ...grpc.CallOption) (*corev1.LookupResponse, error) {
	return &corev1.LookupResponse{Columns: make([]*corev1.Column, len(in.GetKeys())-1)}, nil
}

func (c *shortColumnsCore) WriteSnapshot(context.Context, *corev1.WriteSnapshotRequest, ...grpc.CallOption) (*corev1.WriteSnapshotResponse, error) {
	return &corev1.WriteSnapshotResponse{}, nil
}

// Ответ Lookup с меньшим числом колонок в сценарии 10 даёт FAIL с правилом
// колонок, а не панику в горутине читателя.
func TestConsistentReadShortColumns(t *testing.T) {
	m := coremodel.New()
	m.Put(datasetRows()...)
	r := &Suite{cfg: Config{ConsistentFor: 300 * time.Millisecond}, c: &shortColumnsCore{m: m.Clone()}, m: m}
	err := r.consistentRead(t.Context())
	if err == nil || !strings.Contains(err.Error(), ruleColumns) {
		t.Fatalf("ожидалось нарушение %q, получено %v", ruleColumns, err)
	}
}

// writeVersion пишет версию снапшота с двумя файлами партиций и манифестом.
func writeVersion(t *testing.T, dir string, v int64, createdAt string, extra map[string][]byte) {
	t.Helper()
	vdir := filepath.Join(dir, strconv.FormatInt(v, 10))
	if err := os.MkdirAll(vdir, 0o755); err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	m := snapshot.Manifest{Version: v, SchemaHash: dataset.SchemaHash(), CreatedAt: createdAt, KafkaOffsets: map[string]int64{}}
	for name, data := range map[string][]byte{"part-0.bin": []byte("a"), "part-1.bin": []byte("bb")} {
		m.Files = append(m.Files, snapshot.File{Name: name, CRC32: snapshot.CRC32(data), Rows: &zero})
		extra[name] = data
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	extra[snapshot.ManifestName] = b
	for name, data := range extra {
		if err := os.WriteFile(filepath.Join(vdir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// created_at с долями секунды нарушает правило сценария 12.
func TestSnapshotFilesCreatedAt(t *testing.T) {
	now := time.Date(2026, 1, 15, 10, 41, 8, 123_000_000, time.UTC)
	for _, c := range []struct {
		created string
		ok      bool
	}{
		{now.Truncate(time.Second).Format(time.RFC3339), true},
		{now.Format(time.RFC3339Nano), false},
	} {
		dir := t.TempDir()
		writeVersion(t, dir, 1, c.created, map[string][]byte{})
		r := &Suite{cfg: Config{Partitions: 2, Keep: 1, Files: localfs.SnapshotDir(dir)}, hash: dataset.SchemaHash(),
			m: coremodel.New(), lastVersion: 1, lastNowMs: now.UnixMilli()}
		err := r.snapshotFiles(t.Context())
		if c.ok && err != nil {
			t.Errorf("created_at %s: %v", c.created, err)
		}
		if !c.ok && (err == nil || !strings.Contains(err.Error(), "created_at это now_unix_ms")) {
			t.Errorf("created_at %s: ожидалось нарушение правила created_at, получено %v", c.created, err)
		}
	}
}

// Сценарий 14 портит файл из files манифеста, а не посторонний файл каталога
// версии, даже если тот больше.
func TestCorruptTargetFromManifest(t *testing.T) {
	dir := t.TempDir()
	writeVersion(t, dir, 1, "2026-01-15T10:41:08Z", map[string][]byte{"junk.bin": []byte("большой посторонний файл")})
	tree, err := localfs.SnapshotDir(dir).Tree(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := corruptTarget(1, tree["1"]); err != nil || got != "part-1.bin" {
		t.Fatalf("файл для порчи %q, %v; ожидался part-1.bin", got, err)
	}
	if _, err := corruptTarget(1, map[string][]byte{"junk.bin": []byte("x")}); err == nil {
		t.Fatal("версия без манифеста: ожидалась ошибка")
	}
}

// Каталог без манифеста пропускается, с манифестом обязан называться номером
// версии.
func TestCommitted(t *testing.T) {
	man := map[string][]byte{snapshot.ManifestName: []byte("{}")}
	got, err := committed(map[string]map[string][]byte{"2": man, "3": man, "4": {"part-0.bin.tmp": nil}, "tmp": {}})
	if err != nil || len(got) != 2 || got[0] != 3 || got[1] != 2 {
		t.Fatalf("%v, %v; ожидалось [3 2]", got, err)
	}
	if _, err := committed(map[string]map[string][]byte{"v3": man}); err == nil {
		t.Fatal("каталог v3 с манифестом: ожидалась ошибка")
	}
}
