package contract

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"example.com/card-attrs/checks/internal/domain/metrics"
	"example.com/card-attrs/checks/internal/domain/snapshot"
	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// Сценарий 18 restart_from_snapshot, этап 3, таймаут 120 секунд: события при
// остановленном сервисе и загрузка снапшота после запуска.
func s18RestartFromSnapshot(ctx context.Context, e *Env) error {
	const removed = 30000356 // удаляется на шаге 1, после рестарта остаётся удалённым
	// Шаг 1: три события и удаление, дождаться применения
	var step1 dataset.Event // событие 30000353, его occurred_at проверяется после рестарта
	for _, a := range []int64{30000351, 30000352, 30000353} {
		var err error
		if step1, err = e.publishWeight(ctx, a, 2, 9.5); err != nil {
			return err
		}
	}
	dup, _ := cardEvent(30000352, 2, dataset.WeightCard(30000352, 9.5)) // повторяется на шаге 4 с теми же данными
	if _, err := e.publishWeight(ctx, removed, 2, 9.5, schemaV(2), deleted(true)); err != nil {
		return err
	}
	e.rows-- // модель меняется по опубликованному событию, как в сценарии 13
	for _, a := range []int64{30000351, 30000352, 30000353} {
		if err := e.waitVersion(ctx, a, 2, applyTimeout); err != nil {
			return err
		}
	}
	if err := e.waitDeleted(ctx, removed); err != nil {
		return err
	}
	// Шаг 2: спокойное состояние
	var age float64
	last := "нет данных"
	quiet := func(m metrics.Metrics) (bool, error) {
		sv := int64(m.Sum("snapshot_version"))
		last = fmt.Sprintf("lag 0: %v, overlay_rows %v, snapshot_version %d", lagZero(m), m.Sum("overlay_rows"), sv)
		if !lagZero(m) || m.Sum("overlay_rows") != 0 || !m.Has("overlay_rows") || sv < int64(e.Variant.Keep) {
			return false, nil
		}
		end, err := e.Broker.EndOffsets(ctx, ports.TopicUpdated, ports.TopicPartitions)
		if err != nil {
			return false, err
		}
		tree, err := e.Snapshots.Tree(ctx)
		raw, ok := tree[strconv.FormatInt(sv, 10)][snapshot.ManifestName]
		if err == nil && !ok {
			err = errors.New("нет " + snapshot.ManifestName)
		}
		if err != nil {
			last += fmt.Sprintf("; манифест версии не прочитан: %v", err)
			return false, nil
		}
		man, err := snapshot.ParseManifest(raw)
		if err != nil {
			last += fmt.Sprintf("; манифест версии не разобран: %v", err)
			return false, nil
		}
		if !snapshot.OffsetsEqual(man, end) {
			last += fmt.Sprintf("; kafka_offsets манифеста %v, конечные offset %v", man.KafkaOffsets, end)
			return false, nil
		}
		age = m.Sum("snapshot_age_seconds")
		return true, nil
	}
	if err := poll(ctx, 20*time.Second, 500*time.Millisecond, func() (bool, error) {
		m, err := e.Svc.Metrics(ctx)
		if err == nil {
			return quiet(m)
		}
		return false, nil // ошибка чтения метрик повторяется до таймаута
	}); err != nil {
		return fmt.Errorf("шаг 2: спокойное состояние не наступило за 20 секунд: %s", last)
	}
	if age > 10 {
		return fmt.Errorf("шаг 2: snapshot_age_seconds равен %.1f, при интервале 5 секунд ожидалось не больше 10", age)
	}
	// Шаг 3: остановка и каталог снапшотов
	defer e.ensureApp(ctx)
	if err := e.stopApp(ctx); err != nil {
		return fmt.Errorf("шаг 3: %w", err)
	}
	sd, err := e.readSnapshots(ctx)
	if err != nil {
		return fmt.Errorf("шаг 3: %w", err)
	}
	if len(sd.Versions) != e.Variant.Keep {
		return fmt.Errorf("шаг 3: версий с манифестом %v, ожидалось ровно SNAPSHOT_KEEP = %d", sd.Versions, e.Variant.Keep)
	}
	lastVersion := sd.Versions[len(sd.Versions)-1]
	if err := checkManifest(sd, lastVersion, e.Variant.Parts, e.rows); err != nil {
		return fmt.Errorf("шаг 3: %w", err)
	}
	// Шаг 4: события, пока сервис остановлен
	m351, _ := cardEvent(30000351, 3, dataset.WeightCard(30000351, 3.5))
	m354, _ := cardEvent(30000354, 2, dataset.WeightCard(30000354, 2))
	m355, _ := cardEvent(30000355, 2, dataset.WeightCard(30000355, 2))
	if _, err := e.publish(ctx, m351, m354, m355, dup); err != nil {
		return err
	}
	// Шаги 5 и 6: запуск, сразу после готовности состояния и метрики
	if err := e.startApp(ctx, true); err != nil {
		return fmt.Errorf("шаг 5: %w", err)
	}
	for _, x := range []struct {
		a int64
		v int
		w float64
	}{{30000351, 3, 3.5}, {30000354, 2, 2}, {30000355, 2, 2}, {30000352, 2, 9.5}} {
		if _, err := e.expectState(ctx, x.a, x.v, weightCells(x.a, x.w), ""); err != nil {
			return fmt.Errorf("шаг 6: %w", err)
		}
	}
	st, err := e.expectState(ctx, 30000353, 2, weightCells(30000353, 9.5), step1.OccurredAt)
	if err != nil {
		return fmt.Errorf("шаг 6: %w", err)
	}
	if st.Source != "base" {
		return fmt.Errorf("шаг 6: состояние 30000353: source %q, после загрузки из снапшота ожидался base", st.Source)
	}
	if err := e.expectGone(ctx, removed); err != nil {
		return fmt.Errorf("шаг 6: удалённый до рестарта: %w", err)
	}
	if err := e.expectSpecials(ctx); err != nil {
		return fmt.Errorf("шаг 6: особые артикулы: %w", err)
	}
	m, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if rows := m.Sum("dataset_rows"); int(rows) != e.rows {
		return fmt.Errorf("шаг 6: dataset_rows равен %v, в модели скрипта %d", rows, e.rows)
	}
	if err := expectAbsolute(m, "snapshot_load_total", "result", map[string]float64{"ok": 1, "crc_mismatch": 0, "schema_mismatch": 0, "missing": 0}); err != nil {
		return fmt.Errorf("шаг 6: %w", err)
	}
	if err := expectAbsolute(m, "consumer_events_total", "result", map[string]float64{"applied": 3, "duplicate": 1, "stale": 0, "error": 0}, "topic", ports.TopicUpdated); err != nil {
		return fmt.Errorf("шаг 6: %w: после рестарта читаются только сообщения после offset манифеста", err)
	}
	if err := e.waitLog(ctx, 5*time.Second, "snapshot_loaded", func(rec map[string]any) bool {
		v, ok := rec["version"].(float64)
		return ok && int64(v) == lastVersion && rec["result"] == "ok"
	}); err != nil {
		return fmt.Errorf("в логе нет записи snapshot_loaded с result: ok и version: %d: %w", lastVersion, err)
	}
	// Версия удалённого артикула сохранилась в снапшоте: событие ниже неё
	// устаревшее и артикул не воскрешает.
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if _, err := e.publishWeight(ctx, removed, 1, 1); err != nil {
		return err
	}
	if err := e.expectDeltas(ctx, m0, 5*time.Second, append(eventDeltas(0, 0, 1, 0), metrics.Inc(0, "dataset_rows"))...); err != nil {
		return fmt.Errorf("событие версии 1 для %d, удалённого версией 2 до рестарта: %w", removed, err)
	}
	if err := e.expectGone(ctx, removed); err != nil {
		return fmt.Errorf("после устаревшего события: %w; версия удалённого артикула должна сохраняться в снапшоте", err)
	}
	return nil
}
