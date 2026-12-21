package protocol

import (
	"context"
	"fmt"
	"slices"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 3 load_snapshot_empty, этапы 2 и 3: пустой каталог снапшотов даёт
// NONE с одной попыткой MISSING.
func (r *Suite) loadSnapshotEmpty(ctx context.Context) error {
	resp, err := r.c.LoadSnapshot(ctx, &corev1.LoadSnapshotRequest{})
	if err != nil {
		return callErr("LoadSnapshot", err)
	}
	if resp.GetResult() != corev1.LoadResult_LOAD_RESULT_NONE || resp.GetError() != "" {
		return fail("пустой каталог снапшотов: LoadSnapshot отвечает NONE без error", "NONE", fmt.Sprintf("%s, error %q", resp.GetResult(), resp.GetError()))
	}
	want := []string{"0:ATTEMPT_RESULT_MISSING"}
	if got := attempts(resp); !slices.Equal(got, want) {
		return fail("пригодной версии нет: одна попытка MISSING с версией 0 (core.proto, AttemptResult)", want, got)
	}
	return nil
}
