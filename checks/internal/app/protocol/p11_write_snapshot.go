package protocol

import (
	"context"
	"fmt"
	"maps"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 11 write_snapshot, этапы 2 и 3: SNAPSHOT_KEEP + 1 записей подряд,
// перенос overlay в базу без изменения данных.
func (r *Suite) writeSnapshot(ctx context.Context) error {
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	prev := st.GetSnapshotVersion()
	for i := 0; i <= r.cfg.Keep; i++ {
		resp, err := r.write(ctx)
		if err != nil {
			return err
		}
		if resp.GetVersion() != prev+1 {
			return fail("новая версия на единицу больше последней записанной", prev+1, resp.GetVersion())
		}
		prev = resp.GetVersion()
		r.lastVersion = prev
		got := fmt.Sprintf("rows %d, files %d, offsets %v, dataset_rows %d, overlay_rows %d", resp.GetRows(), resp.GetFiles(), resp.GetOffsets(), resp.GetDatasetRows(), resp.GetOverlayRows())
		want := fmt.Sprintf("rows %d, files %d, offsets %v, dataset_rows %d, overlay_rows 0", r.m.Live(), r.cfg.Partitions, r.m.Offsets, r.m.Live())
		if !maps.Equal(resp.GetOffsets(), r.m.Offsets) {
			got += " (offsets не совпали)"
		}
		if got != want {
			return fail("WriteSnapshot: rows неудалённых по файлам версии, файлов PARTITIONS, offsets представления, после записи overlay перенесён в базу (контракт, раздел 7; core.proto, WriteSnapshotResponse)", want, got)
		}
		if i > 0 && resp.GetRebased() {
			return fail("WriteSnapshot без изменений: rebased ложно, база не пересобирается", false, true)
		}
	}
	st, err = r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	if st.GetSnapshotVersion() != r.lastVersion || st.GetSnapshotUnixMs() != r.lastNowMs || st.GetOverlayRows() != 0 {
		return fail("Stats после записи: snapshot_version, snapshot_unix_ms из now_unix_ms запроса, overlay_rows 0",
			fmt.Sprintf("%d, %d, 0", r.lastVersion, r.lastNowMs), fmt.Sprintf("%d, %d, %d", st.GetSnapshotVersion(), st.GetSnapshotUnixMs(), st.GetOverlayRows()))
	}
	if err := r.lookup(ctx, r.m.Articles(), allKeys()); err != nil {
		return fmt.Errorf("перенос overlay в базу не меняет данные, видимые читателю: %w", err)
	}
	r.note = fmt.Sprintf("  версии до %d", r.lastVersion)
	return nil
}
