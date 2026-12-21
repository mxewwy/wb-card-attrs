package protocol

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"

	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 1 before_init, этапы 2 и 3: до Init все вызовы, кроме Init и
// Stats, отвечают FAILED_PRECONDITION; ядро должно быть свежим.
func (r *Suite) beforeInit(ctx context.Context) error {
	st, err := r.c.Stats(ctx, &corev1.StatsRequest{})
	if err != nil {
		return callErr("Stats до Init", err)
	}
	if st.GetReady() || st.GetDatasetRows() != 0 {
		return fmt.Errorf("ядро не чистое: Stats до Init показывает ready %v, dataset_rows %d; нужно свежее ядро с пустым томом снапшотов (make corecheck пересоздаёт его сам)", st.GetReady(), st.GetDatasetRows())
	}
	var errs []error
	check := func(call string, err error) {
		if e := wantCode(call, ruleBeforeInit, err, codes.FailedPrecondition); e != nil {
			errs = append(errs, e)
		}
	}
	_, err = r.c.Lookup(ctx, &corev1.LookupRequest{Articles: []int64{firstArticle}, Keys: []uint32{0}})
	check("Lookup", err)
	_, err = r.c.State(ctx, &corev1.StateRequest{Article: firstArticle})
	check("State", err)
	_, err = r.c.Apply(ctx, &corev1.ApplyRequest{Rows: protoRows(linked(firstArticle, 2))})
	check("Apply", err)
	_, err = r.c.WriteSnapshot(ctx, &corev1.WriteSnapshotRequest{NowUnixMs: time.Now().UnixMilli()})
	check("WriteSnapshot", err)
	_, err = r.c.LoadSnapshot(ctx, &corev1.LoadSnapshotRequest{})
	check("LoadSnapshot", err)
	_, err = r.sendBootstrap(ctx, nil)
	check("Bootstrap", err)
	return join(errs)
}
