package protocol

import (
	"context"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/domain/snapshot"
)

// Сценарий 12 snapshot_files, этап 2: каталог снапшотов, манифест, CRC и
// kafka_offsets по разделу 7 контракта.
func (r *Suite) snapshotFiles(ctx context.Context) error {
	tree, err := r.cfg.Files.Tree(ctx)
	if err != nil {
		return fmt.Errorf("каталог снапшотов не читается: %w", err)
	}
	versions, err := committed(tree)
	if err != nil {
		return err
	}
	if len(versions) != r.cfg.Keep || versions[0] != r.lastVersion {
		return fail("после коммита остаются SNAPSHOT_KEEP последних версий с манифестом (контракт, раздел 7)",
			fmt.Sprintf("%d версий, последняя %d", r.cfg.Keep, r.lastVersion), versions)
	}
	var m snapshot.Manifest // последней версии, она первая в versions
	for i, v := range versions {
		mv, err := r.checkVersion(v, tree[strconv.FormatInt(v, 10)])
		if err != nil {
			return err
		}
		if i == 0 {
			m = mv
		}
	}
	files := tree[strconv.FormatInt(r.lastVersion, 10)]
	wantOffsets := map[string]int64{}
	for p, off := range r.m.Offsets {
		wantOffsets[strconv.Itoa(int(p))] = off
	}
	if !maps.Equal(m.KafkaOffsets, wantOffsets) {
		return fail("kafka_offsets последней версии это offsets представления, из которого она записана, ключи номерами партиций строкой", wantOffsets, m.KafkaOffsets)
	}
	created, err := time.Parse(time.RFC3339, m.CreatedAt)
	if err != nil {
		return err
	}
	if want := time.UnixMilli(r.lastNowMs).UTC().Truncate(time.Second); !created.Equal(want) {
		return fail("created_at это now_unix_ms запроса WriteSnapshot с точностью до секунды", want.Format(time.RFC3339), m.CreatedAt)
	}
	total := int64(0)
	for _, f := range m.Files {
		total += *f.Rows
	}
	if total != int64(r.m.Live()) {
		return fail("сумма rows по files это число неудалённых артикулов", r.m.Live(), total)
	}
	for name := range files {
		if strings.HasSuffix(name, ".tmp") {
			return fail("временные файлы переименованы до коммита", "нет файлов .tmp", name)
		}
	}
	return nil
}
