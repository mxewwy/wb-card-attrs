package protocol

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"

	"example.com/card-attrs/checks/internal/domain/coremodel"
	"example.com/card-attrs/checks/internal/domain/snapshot"
	"example.com/card-attrs/checks/internal/scenario"
	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

func attempts(resp *corev1.LoadSnapshotResponse) []string {
	out := []string{}
	for _, a := range resp.GetAttempts() {
		out = append(out, fmt.Sprintf("%d:%s", a.GetVersion(), a.GetResult()))
	}
	return out
}

func (r *Suite) sendBootstrap(ctx context.Context, rows []*dataset.Row) (*corev1.BootstrapResponse, error) {
	stream, err := r.c.Bootstrap(ctx)
	if err != nil {
		return nil, err
	}
	for i := 0; i < len(rows); i += 512 {
		chunk := rows[i:min(i+512, len(rows))]
		if err := stream.Send(&corev1.BootstrapChunk{Rows: protoRows(chunk...)}); err != nil {
			break // ошибку ядра вернёт CloseAndRecv
		}
	}
	return stream.CloseAndRecv()
}

// lookup вызывает Lookup и сверяет ответ с моделью: not_found, число и
// кодировку колонок, форму каждой колонки и каждую ячейку.
func (r *Suite) lookup(ctx context.Context, articles []int64, keys []uint32) error {
	resp, err := r.c.Lookup(ctx, &corev1.LookupRequest{Articles: articles, Keys: keys})
	if err != nil {
		return callErr("Lookup", err)
	}
	wantNF := []uint32{}
	for p, a := range articles {
		if _, ok := r.m.Visible(a); !ok {
			wantNF = append(wantNF, uint32(p))
		}
	}
	if !slices.Equal(resp.GetNotFound(), wantNF) {
		return fail("not_found это позиции ненайденных и удалённых артикулов по возрастанию (core.proto, LookupResponse)", wantNF, resp.GetNotFound())
	}
	if len(resp.GetColumns()) != len(keys) {
		return fail(ruleColumns, len(keys), len(resp.GetColumns()))
	}
	var errs []error
	for ci, ki := range keys {
		k := dataset.Keys()[ki]
		cells, err := decodeColumn(k, resp.GetColumns()[ci], len(articles))
		if err != nil {
			return fmt.Errorf("колонка %d (ключ %s): %w", ci, k.Name, err)
		}
		for p, a := range articles {
			want := dataset.Cell{}
			if row, ok := r.m.Visible(a); ok {
				want = row.Cells[ki]
			}
			if !sameCell(k, want, cells[p]) {
				errs = append(errs, fail(fmt.Sprintf("значение ячейки по последней применённой версии; артикул %d, позиция %d, ключ %s", a, p, k.Name),
					cellString(k, want), cellString(k, cells[p])))
			}
		}
	}
	return join(errs)
}

// checkState сверяет State артикула с моделью.
func (r *Suite) checkState(ctx context.Context, article int64, source corev1.Source) error {
	resp, err := r.c.State(ctx, &corev1.StateRequest{Article: article})
	if err != nil {
		return callErr("State", err)
	}
	want, ok := r.m.Visible(article)
	if !ok {
		if resp.GetFound() {
			return fail(fmt.Sprintf("State артикула %d, которого нет или он удалён: found ложно", article), false, true)
		}
		return nil
	}
	if !resp.GetFound() || resp.GetVersion() != want.Version || resp.GetUpdatedAtUnixNano() != want.UpdatedAt {
		return fail(fmt.Sprintf("State артикула %d: версия и updated_at последнего применённого события", article),
			fmt.Sprintf("found true, version %d, updated_at %d", want.Version, want.UpdatedAt),
			fmt.Sprintf("found %v, version %d, updated_at %d", resp.GetFound(), resp.GetVersion(), resp.GetUpdatedAtUnixNano()))
	}
	if source != corev1.Source_SOURCE_UNSPECIFIED && resp.GetSource() != source {
		return fail(fmt.Sprintf("State артикула %d: source", article), source, resp.GetSource())
	}
	if len(resp.GetCells()) != dataset.Len() {
		return fail("State: cells по ключам каталога в порядке Init", dataset.Len(), len(resp.GetCells()))
	}
	for i, k := range dataset.Keys() {
		pc := resp.GetCells()[i]
		got := dataset.Cell{Status: dataset.Status(pc.GetStatus()), Int: pc.GetIntValue(), Float: pc.GetFloatValue(), Str: pc.GetStrValue()}
		if !sameCell(k, want.Cells[i], got) {
			return fail(fmt.Sprintf("State артикула %d, ключ %s", article, k.Name), cellString(k, want.Cells[i]), cellString(k, got))
		}
	}
	return nil
}

// apply вызывает Apply и сверяет решения с моделью, применив к ней те же строки.
func (r *Suite) apply(ctx context.Context, rows []*dataset.Row, offsets map[int32]int64) (*corev1.ApplyResponse, error) {
	resp, err := r.c.Apply(ctx, &corev1.ApplyRequest{Rows: protoRows(rows...), Offsets: offsets})
	if err != nil {
		return nil, callErr("Apply", err)
	}
	ds, known := r.m.Apply(rows)
	maps.Copy(r.m.Offsets, offsets)
	var results []corev1.Decision
	applied := 0
	for _, d := range ds {
		results = append(results, corev1.Decision(d))
		if d == coremodel.Applied {
			applied++
		}
	}
	if !slices.Equal(resp.GetResults(), results) || !slices.Equal(resp.GetKnownVersions(), known) || resp.GetApplied() != int64(applied) {
		return nil, fail("решение по версии с учётом предыдущих строк того же вызова: выше известной APPLIED, равная DUPLICATE, ниже STALE, версия удалённого известна; known_versions это версия до строки, 0 для нового артикула (контракт, раздел 3; core.proto, ApplyResponse)",
			fmt.Sprintf("results %v, known %v, applied %d", results, known, applied),
			fmt.Sprintf("results %v, known %v, applied %d", resp.GetResults(), resp.GetKnownVersions(), resp.GetApplied()))
	}
	if resp.GetRows() != int64(r.m.Live()) {
		return nil, fail("ApplyResponse.rows это число видимых артикулов после публикации", r.m.Live(), resp.GetRows())
	}
	return resp, nil
}

func (r *Suite) checkOffsets(ctx context.Context, rule string) error {
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	if !maps.Equal(st.GetOffsets(), r.m.Offsets) {
		return fail(rule, r.m.Offsets, st.GetOffsets())
	}
	return nil
}

func (r *Suite) write(ctx context.Context) (*corev1.WriteSnapshotResponse, error) {
	now := time.Now().UnixMilli()
	resp, err := r.c.WriteSnapshot(ctx, &corev1.WriteSnapshotRequest{NowUnixMs: now})
	if err != nil {
		return nil, callErr("WriteSnapshot", err)
	}
	r.lastNowMs = now
	return resp, nil
}

var crcHex = regexp.MustCompile(`^[0-9a-f]{8}$`)

// committed возвращает версии с манифестом по убыванию. Как в snapshot.NewDir,
// каталог без манифеста пропускается, а с манифестом обязан называться номером
// версии.
func committed(tree map[string]map[string][]byte) ([]int64, error) {
	var out []int64
	for name, files := range tree {
		if _, ok := files[snapshot.ManifestName]; !ok {
			continue
		}
		v, ok := snapshot.Version(name)
		if !ok {
			return nil, fail("каталог версии с manifest.json называется номером версии: целое десятичное число без ведущих нулей от 1 (контракт, раздел 7)", "номер версии", name)
		}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] > out[j] })
	return out, nil
}

// checkVersion проверяет манифест и файлы одной версии по контракту, раздел 7.
func (r *Suite) checkVersion(v int64, files map[string][]byte) (snapshot.Manifest, error) {
	m, err := snapshot.ParseManifest(files[snapshot.ManifestName])
	if err != nil {
		return m, fail(fmt.Sprintf("manifest.json версии %d это JSON с полями контракта, раздел 7", v), "JSON", err)
	}
	rule := func(s string) string {
		return fmt.Sprintf("манифест версии %d: %s (контракт, раздел 7)", v, s)
	}
	if m.Version != v {
		return m, fail(rule("version совпадает с именем каталога"), v, m.Version)
	}
	if m.SchemaHash != r.hash {
		return m, fail(rule("schema_hash совпадает с schema_hash из Init"), r.hash, m.SchemaHash)
	}
	if _, err := time.Parse(time.RFC3339, m.CreatedAt); err != nil {
		return m, fail(rule("created_at в RFC 3339"), "RFC 3339", m.CreatedAt)
	}
	if len(m.Files) != r.cfg.Partitions {
		return m, fail(rule("files: ровно PARTITIONS элементов, включая пустые партиции"), r.cfg.Partitions, len(m.Files))
	}
	names := map[string]bool{}
	for _, f := range m.Files {
		data, ok := files[f.Name]
		switch {
		case f.Name == "" || strings.ContainsAny(f.Name, `/\`) || names[f.Name]:
			return m, fail(rule("name это имя файла в каталоге версии без повторов"), "имя файла", f.Name)
		case !ok:
			return m, fail(rule("файл из files лежит в каталоге версии"), f.Name, "файла нет")
		case !crcHex.MatchString(f.CRC32):
			return m, fail(rule("crc32 это 8 шестнадцатеричных цифр в нижнем регистре"), "8 hex-цифр", f.CRC32)
		case snapshot.CRC32(data) != f.CRC32:
			return m, fail(rule("crc32 это CRC-32 IEEE всего файла "+f.Name), snapshot.CRC32(data), f.CRC32)
		case f.Rows == nil || *f.Rows < 0:
			return m, fail(rule("rows это число неудалённых артикулов партиции"), "целое не меньше 0", f.Rows)
		}
		names[f.Name] = true
	}
	return m, nil
}

// restart перезапускает ядро и ждёт, пока оно ответит на Stats.
func (r *Suite) restart(ctx context.Context) error {
	if err := r.cfg.Restart(ctx); err != nil {
		return fmt.Errorf("рестарт ядра: %w", err)
	}
	var last error
	if scenario.Poll(ctx, 30*time.Second, 200*time.Millisecond, func() (bool, error) {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, last = r.c.Stats(cctx, &corev1.StatsRequest{})
		return last == nil, nil
	}) != nil {
		return fmt.Errorf("ядро не ответило на Stats за 30 секунд после рестарта: %w", last)
	}
	return nil
}

// reload перезапускает ядро, проверяет потерю состояния и вызывает Init и LoadSnapshot.
func (r *Suite) reload(ctx context.Context) (*corev1.LoadSnapshotResponse, error) {
	if err := r.restart(ctx); err != nil {
		return nil, err
	}
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return nil, callErr("Stats после рестарта", err)
	}
	if st.GetReady() {
		return nil, fail("после рестарта ядро без состояния: Stats.ready ложно до Init и загрузки", false, true)
	}
	_, err = r.c.Lookup(ctx, &corev1.LookupRequest{Articles: []int64{firstArticle}, Keys: []uint32{0}})
	if e := wantCode("Lookup после рестарта", ruleBeforeInit+"; так шлюз узнаёт, что ядро перезапустилось", err, codes.FailedPrecondition); e != nil {
		return nil, e
	}
	in, err := r.c.Init(ctx, &corev1.InitRequest{Keys: protoKeys(dataset.Keys())})
	if err != nil {
		return nil, callErr("Init после рестарта", err)
	}
	if in.GetLoaded() || in.GetSchemaHash() != r.hash {
		return nil, fail("Init после рестарта: тот же schema_hash, loaded ложно", fmt.Sprintf("%s, false", r.hash), fmt.Sprintf("%s, %v", in.GetSchemaHash(), in.GetLoaded()))
	}
	resp, err := r.c.LoadSnapshot(ctx, &corev1.LoadSnapshotRequest{})
	if err != nil {
		return nil, callErr("LoadSnapshot", err)
	}
	return resp, nil
}
