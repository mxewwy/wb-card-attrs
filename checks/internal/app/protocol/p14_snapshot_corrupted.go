package protocol

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"example.com/card-attrs/checks/internal/domain/snapshot"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 14 snapshot_corrupted, этап 3: испорченный файл последней версии,
// откат к предыдущей и номер следующей версии.
func (r *Suite) snapshotCorrupted(ctx context.Context) error {
	w1, err := r.write(ctx)
	if err != nil {
		return err
	}
	before := r.m.Clone()
	if _, err := r.apply(ctx, []*dataset.Row{linked(fallbackArticle, 2)}, map[int32]int64{0: r.m.Offsets[0] + 10}); err != nil {
		return err
	}
	w2, err := r.write(ctx)
	if err != nil {
		return err
	}
	r.lastVersion = w2.GetVersion()
	tree, err := r.cfg.Files.Tree(ctx)
	if err != nil {
		return fmt.Errorf("каталог снапшотов не читается: %w", err)
	}
	dir := strconv.FormatInt(w2.GetVersion(), 10)
	victim, err := corruptTarget(w2.GetVersion(), tree[dir])
	if err != nil {
		return err
	}
	off := len(tree[dir][victim]) / 2
	if err := r.cfg.Files.Put(ctx, dir, victim, off, tree[dir][victim][off]^0xff); err != nil {
		return fmt.Errorf("порча файла %s/%s: %w", dir, victim, err)
	}
	resp, err := r.reload(ctx)
	if err != nil {
		return err
	}
	r.m = before
	wantAttempts := []string{fmt.Sprintf("%d:ATTEMPT_RESULT_CRC_MISMATCH", w2.GetVersion()), fmt.Sprintf("%d:ATTEMPT_RESULT_OK", w1.GetVersion())}
	if !slices.Equal(attempts(resp), wantAttempts) || resp.GetVersion() != w1.GetVersion() || !maps.Equal(resp.GetOffsets(), before.Offsets) {
		return fail(fmt.Sprintf("байт файла %s последней версии испорчен: попытка CRC_MISMATCH и откат к предыдущей версии с её данными и offsets (контракт, раздел 7)", victim),
			fmt.Sprintf("attempts %v, version %d, offsets %v", wantAttempts, w1.GetVersion(), before.Offsets),
			fmt.Sprintf("attempts %v, version %d, offsets %v", attempts(resp), resp.GetVersion(), resp.GetOffsets()))
	}
	if err := r.lookup(ctx, r.m.Articles(), allKeys()); err != nil {
		return fmt.Errorf("данные предыдущей версии после отката: %w", err)
	}
	w3, err := r.write(ctx)
	if err != nil {
		return err
	}
	if w3.GetVersion() != w2.GetVersion()+1 {
		return fail("новая версия больше любой существующей в каталоге, включая испорченные (контракт, раздел 7)", w2.GetVersion()+1, w3.GetVersion())
	}
	r.lastVersion = w3.GetVersion()
	tree, err = r.cfg.Files.Tree(ctx)
	if err != nil {
		return err
	}
	versions, err := committed(tree)
	if err != nil {
		return err
	}
	if len(versions) > r.cfg.Keep {
		return fail("после коммита остаются не больше SNAPSHOT_KEEP версий с манифестом", r.cfg.Keep, versions)
	}
	return nil
}

// corruptTarget выбирает, как сценарий 23, самый большой непустой файл из
// files манифеста.
func corruptTarget(v int64, files map[string][]byte) (string, error) {
	m, err := snapshot.ParseManifest(files[snapshot.ManifestName])
	if err != nil {
		return "", fail(fmt.Sprintf("manifest.json версии %d это JSON с полями контракта, раздел 7", v), "JSON", err)
	}
	if victim := snapshot.Largest(m, files); victim != "" {
		return victim, nil
	}
	return "", fmt.Errorf("в версии %d нет непустого файла партиции из files манифеста", v)
}
