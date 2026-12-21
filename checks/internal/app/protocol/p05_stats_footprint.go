package protocol

import (
	"context"
	"fmt"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// bytesPerRowMax тот же, что в сценарии 20 контракта: dataset_bytes_per_row
// шлюз считает из этого же ответа Stats.
const bytesPerRowMax = 64

// Сценарий 5 stats_footprint, этап 2: байты по колонкам базы и не больше
// bytesPerRowMax байт на строку.
func (r *Suite) statsFootprint(ctx context.Context) error {
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	got := map[string]int64{}
	total := int64(0)
	for _, cb := range st.GetColumnBytes() {
		got[cb.GetColumn()] = cb.GetBytes()
		total += cb.GetBytes()
	}
	want := append([]string{"index", "version", "updated_at", "deleted", "status"}, dataset.KeyNames()...)
	for _, c := range want {
		if got[c] <= 0 {
			return fail("column_bytes по колонкам базы: index, version, updated_at, deleted, status и по ключу, каждая больше нуля (core.proto, StatsResponse)", want, got)
		}
	}
	if st.GetBaseRows() < st.GetDatasetRows() || st.GetBaseRows() == 0 {
		return fail("base_rows это строки базы вместе с удалёнными", fmt.Sprintf("не меньше dataset_rows %d", st.GetDatasetRows()), st.GetBaseRows())
	}
	per := float64(total) / float64(st.GetBaseRows())
	if per > bytesPerRowMax {
		return fail(fmt.Sprintf("сумма column_bytes на строку базы не больше %d байт на датасете проверки (контракт, раздел 6, сценарий 20)", bytesPerRowMax),
			fmt.Sprintf("<= %d", bytesPerRowMax), fmt.Sprintf("%.1f: %v", per, got))
	}
	r.note = fmt.Sprintf("  %.1f байта на строку", per)
	return nil
}
