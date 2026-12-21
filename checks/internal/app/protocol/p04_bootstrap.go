package protocol

import (
	"context"
	"fmt"
	"slices"

	"example.com/card-attrs/checks/internal/domain/coremodel"
	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 4 bootstrap, этапы 2 и 3: поток бутстрапа с повтором, новой и
// старой версией в хвосте; решения по версии сквозь чанки.
func (r *Suite) bootstrap(ctx context.Context) error {
	rows := datasetRows()
	if len(rows) != lastArticle-firstArticle+1 {
		return fmt.Errorf("датасет проверки: %d строк, ожидалось 1000", len(rows))
	}
	bumped := linked(bumpedInBootstrap, 2)
	stale := *rows[bumpedInBootstrap-firstArticle]
	// Хвост потока: повтор первой строки (duplicate), новая версия артикула
	// (applied) и его старая версия после новой (stale).
	stream := append(slices.Clone(rows), rows[0], bumped, &stale)
	resp, err := r.sendBootstrap(ctx, stream)
	if err != nil {
		return callErr("Bootstrap", err)
	}
	r.m = coremodel.New()
	r.m.Put(rows...)
	r.m.Put(bumped)
	rule := "Bootstrap решает судьбу строк по версии в порядке потока: rejected это позиции проигравших строк сквозь все чанки (core.proto, BootstrapResponse)"
	if got := fmt.Sprintf("applied %d, rejected %v, rows %d", resp.GetApplied(), resp.GetRejected(), resp.GetRows()); got != "applied 1001, rejected [1000 1002], rows 1000" {
		return fail(rule, "applied 1001, rejected [1000 1002], rows 1000", got)
	}
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats", err)
	}
	if !st.GetReady() || st.GetDatasetRows() != 1000 || st.GetOverlayRows() != 0 || len(st.GetOffsets()) != 0 {
		return fail("после Bootstrap: ready, 1000 строк, пустой overlay и пустые offsets", "ready true, dataset_rows 1000, overlay_rows 0, offsets {}",
			fmt.Sprintf("ready %v, dataset_rows %d, overlay_rows %d, offsets %v", st.GetReady(), st.GetDatasetRows(), st.GetOverlayRows(), st.GetOffsets()))
	}
	in, err := r.c.Init(ctx, &corev1.InitRequest{Keys: protoKeys(dataset.Keys())})
	if err != nil {
		return callErr("Init после Bootstrap", err)
	}
	if !in.GetLoaded() {
		return fail("Init после загрузки датасета сообщает loaded: шлюз перезапустился, ядро нет (core.proto, InitResponse)", true, false)
	}
	r.note = fmt.Sprintf("  бутстрап %d мкс", resp.GetDurationUs())
	return nil
}
