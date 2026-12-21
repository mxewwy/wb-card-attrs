package protocol

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 13 restart_load, этап 3: после рестарта ядро без состояния, загрузка
// последней версии с её offsets и данными.
func (r *Suite) restartLoad(ctx context.Context) error {
	resp, err := r.reload(ctx)
	if err != nil {
		return err
	}
	wantCreated := r.lastNowMs / 1000 * 1000
	want := fmt.Sprintf("OK, version %d, rows %d, offsets %v, created %d, attempts [%d:ATTEMPT_RESULT_OK]", r.lastVersion, r.m.Live(), r.m.Offsets, wantCreated, r.lastVersion)
	got := fmt.Sprintf("%s, version %d, rows %d, offsets %v, created %d, attempts %v", strings.TrimPrefix(resp.GetResult().String(), "LOAD_RESULT_"),
		resp.GetVersion(), resp.GetRows(), resp.GetOffsets(), resp.GetCreatedUnixMs(), attempts(resp))
	if !maps.Equal(resp.GetOffsets(), r.m.Offsets) {
		got += " (offsets не совпали)"
	}
	if got != want {
		return fail("LoadSnapshot загружает последнюю версию: offsets и created_at из манифеста, rows видимых артикулов (контракт, раздел 7; core.proto, LoadSnapshotResponse)", want, got)
	}
	if err := r.lookup(ctx, r.m.Articles(), allKeys()); err != nil {
		return fmt.Errorf("данные после загрузки снапшота: %w", err)
	}
	for _, a := range []int64{updatedArticle, newArticle, returnedArticle, linkedFirst, bumpedInBootstrap} {
		if err := r.checkState(ctx, a, corev1.Source_SOURCE_BASE); err != nil {
			return err
		}
	}
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	if !st.GetReady() || st.GetDatasetRows() != int64(r.m.Live()) || st.GetOverlayRows() != 0 || st.GetSnapshotVersion() != r.lastVersion || !maps.Equal(st.GetOffsets(), r.m.Offsets) {
		return fail("Stats после загрузки: ready, строки, пустой overlay, версия снапшота и offsets",
			fmt.Sprintf("ready true, rows %d, overlay 0, version %d, offsets %v", r.m.Live(), r.lastVersion, r.m.Offsets),
			fmt.Sprintf("ready %v, rows %d, overlay %d, version %d, offsets %v", st.GetReady(), st.GetDatasetRows(), st.GetOverlayRows(), st.GetSnapshotVersion(), st.GetOffsets()))
	}
	// Версия удалённого артикула пережила снапшот: старое событие его не воскрешает.
	if _, err := r.apply(ctx, []*dataset.Row{linked(deletedArticle, 1)}, nil); err != nil {
		return fmt.Errorf("версия удалённого артикула после рестарта: %w", err)
	}
	var d time.Duration
	for _, a := range resp.GetAttempts() {
		d += time.Duration(a.GetDurationUs()) * time.Microsecond
	}
	r.note = fmt.Sprintf("  загрузка %v", d)
	return nil
}
