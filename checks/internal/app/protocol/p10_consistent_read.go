package protocol

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 10 consistent_read, этап 3: Lookup под Apply и WriteSnapshot
// видит все ячейки ответа из одной версии, представление не откатывается.
func (r *Suite) consistentRead(ctx context.Context) error {
	articles := seq(linkedFirst, linkedLast-linkedFirst+1)
	round := func(v int64) []*dataset.Row {
		rows := make([]*dataset.Row, len(articles))
		for i, a := range articles {
			rows[i] = linked(a, v)
		}
		return rows
	}
	// Первая версия linked меняет обычные карточки на связанные значения.
	start := int64(2)
	if _, err := r.apply(ctx, round(start), nil); err != nil {
		return err
	}

	deadline := time.Now().Add(r.cfg.ConsistentFor)
	var done atomic.Bool
	var last atomic.Int64
	last.Store(start)
	var wg sync.WaitGroup
	errc := make(chan error, 16)
	report := func(err error) {
		select {
		case errc <- err:
		default:
		}
	}
	wg.Go(func() { // писатель: каждая версия меняет все ячейки 50 артикулов одним Apply
		defer done.Store(true)
		for v := start + 1; time.Now().Before(deadline) && ctx.Err() == nil; v++ {
			if _, err := r.c.Apply(ctx, &corev1.ApplyRequest{Rows: protoRows(round(v)...), Offsets: map[int32]int64{2: 100 + v}}); err != nil {
				report(callErr("Apply писателя", err))
				return
			}
			last.Store(v)
		}
	})
	wg.Go(func() { // запись снапшота во время чтения: перенос overlay в базу тоже не рвёт строки
		for !done.Load() && ctx.Err() == nil {
			if _, err := r.c.WriteSnapshot(ctx, &corev1.WriteSnapshotRequest{NowUnixMs: time.Now().UnixMilli()}); err != nil {
				report(callErr("WriteSnapshot во время Apply", err))
				return
			}
			time.Sleep(150 * time.Millisecond)
		}
	})
	var reads atomic.Int64
	var seenMu sync.Mutex
	seen := map[int64]bool{}
	keys := allKeys()
	items := slices.Index(dataset.KeyNames(), dataset.KeyItems) // linked пишет в items_in_pack номер версии
	for range 3 {
		wg.Go(func() { // читатель: в одном ответе все 50 артикулов одной версии
			prev := int64(0)
			for !done.Load() && ctx.Err() == nil {
				resp, err := r.c.Lookup(ctx, &corev1.LookupRequest{Articles: articles, Keys: keys})
				if err != nil {
					report(callErr("Lookup читателя", err))
					return
				}
				reads.Add(1)
				if len(resp.GetColumns()) != len(keys) {
					report(fail(ruleColumns, len(keys), len(resp.GetColumns())))
					return
				}
				cols := make([][]dataset.Cell, len(keys))
				for ci, ki := range keys {
					if cols[ci], err = decodeColumn(dataset.Keys()[ki], resp.GetColumns()[ci], len(articles)); err != nil {
						report(err)
						return
					}
				}
				v := int64(cols[items][0].Int)
				if v < prev {
					report(fail("представление не откатывается: следующий Lookup не старше предыдущего", fmt.Sprintf("версия не ниже %d", prev), v))
					return
				}
				prev = v
				want := linked(linkedFirst, v) // ячейки linked не зависят от артикула
				for p := range articles {
					for ci, ki := range keys {
						if !sameCell(dataset.Keys()[ki], want.Cells[ki], cols[ci][p]) {
							report(fail(ruleOneView, fmt.Sprintf("артикул %d, ключ %s из версии %d, как items первого артикула", articles[p], dataset.Keys()[ki].Name, v),
								cellString(dataset.Keys()[ki], cols[ci][p])))
							return
						}
					}
				}
				seenMu.Lock()
				seen[v] = true
				seenMu.Unlock()
			}
		})
	}
	wg.Wait()
	close(errc)
	if err := <-errc; err != nil {
		return err
	}
	if len(seen) < 3 {
		return fmt.Errorf("читатели увидели %d разных версий за %v; сценарий не проверил чтение под записью, ядро отвечает слишком медленно", len(seen), r.cfg.ConsistentFor)
	}
	v := last.Load()
	r.m.Put(round(v)...)
	if v > start { // offsets несёт только Apply писателя, первый Apply сценария идёт без них
		r.m.Offsets[2] = 100 + v
	}
	if err := r.lookup(ctx, articles, allKeys()); err != nil {
		return fmt.Errorf("после записи: %w", err)
	}
	if err := r.checkOffsets(ctx, "offsets последнего Apply"); err != nil {
		return err
	}
	r.note = fmt.Sprintf("  %d версий, %d чтений", v-start, reads.Load())
	return nil
}
