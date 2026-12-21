package protocol

import (
	"context"
	"fmt"
	"maps"

	"example.com/card-attrs/internal/dataset"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// Сценарий 9 apply_versions, этап 3: решения по версии в одном вызове Apply,
// удаление и возвращение артикула, слияние offsets.
func (r *Suite) applyVersions(ctx context.Context) error {
	resp, err := r.apply(ctx, []*dataset.Row{
		linked(updatedArticle, 2),   // APPLIED, известна 1
		linked(updatedArticle, 2),   // DUPLICATE, известна 2 из той же пачки
		linked(updatedArticle, 1),   // STALE
		linked(newArticle, 5),       // APPLIED, новый артикул при любой версии
		deleted(returnedArticle, 2), // APPLIED, удаление
		linked(returnedArticle, 1),  // STALE: версия удалённого известна
		deleted(deletedArticle, 2),  // APPLIED, удаление
	}, map[int32]int64{0: 5, 1: 3, 2: 0})
	if err != nil {
		return err
	}
	if resp.GetOverlayRows() != 4 {
		return fail("overlay_rows после публикации: строки, изменённые после базы", 4, resp.GetOverlayRows())
	}
	if err := r.checkOffsets(ctx, "Apply публикует offsets вместе с данными: Stats.offsets после Apply"); err != nil {
		return err
	}
	probe := []int64{updatedArticle, newArticle, returnedArticle, deletedArticle, firstArticle}
	if err := r.lookup(ctx, probe, allKeys()); err != nil {
		return fmt.Errorf("чтение после Apply: %w", err)
	}
	if err := r.checkState(ctx, updatedArticle, corev1.Source_SOURCE_OVERLAY); err != nil {
		return err
	}
	if err := r.checkState(ctx, deletedArticle, corev1.Source_SOURCE_UNSPECIFIED); err != nil {
		return err
	}
	// Возврат удалённого артикула и повтор удаления старой версией.
	if _, err := r.apply(ctx, []*dataset.Row{deleted(returnedArticle, 1), linked(returnedArticle, 3)}, map[int32]int64{0: 7}); err != nil {
		return err
	}
	if err := r.checkOffsets(ctx, "offsets сливаются по партициям: партиция, которой нет в запросе, сохраняет offset"); err != nil {
		return err
	}
	// Вызов без строк только двигает offsets.
	resp, err = r.apply(ctx, nil, map[int32]int64{1: 4})
	if err != nil {
		return err
	}
	if len(resp.GetResults()) != 0 {
		return fail("Apply без строк: results пуст", 0, len(resp.GetResults()))
	}
	if err := r.checkOffsets(ctx, "Apply без строк публикует offsets"); err != nil {
		return err
	}
	in, err := r.c.Init(ctx, &corev1.InitRequest{Keys: protoKeys(dataset.Keys())})
	if err != nil {
		return callErr("Init", err)
	}
	if !in.GetLoaded() || !maps.Equal(in.GetOffsets(), r.m.Offsets) {
		return fail("Init загруженного ядра отдаёт loaded и offsets текущего представления", r.m.Offsets, fmt.Sprintf("loaded %v, offsets %v", in.GetLoaded(), in.GetOffsets()))
	}
	return r.lookup(ctx, []int64{returnedArticle, deletedArticle}, allKeys())
}
