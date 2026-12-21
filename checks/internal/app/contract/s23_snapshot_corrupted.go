package contract

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/domain/snapshot"
	"example.com/card-attrs/checks/internal/ports"
)

// Сценарий 23 snapshot_corrupted, этап 3, факультативный, таймаут 120 секунд:
// откат к предыдущей версии после порчи последней.
func s23SnapshotCorrupted(ctx context.Context, e *Env) error {
	const a = 30000451
	// Шаг 1: событие и три новые версии снапшота после него
	if _, err := e.publishWeight(ctx, a, 2, 4.5); err != nil {
		return err
	}
	if err := e.waitVersion(ctx, a, 2, applyTimeout); err != nil {
		return err
	}
	m0, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	sv0, written0 := m0.Sum("snapshot_version"), m0.Sum("snapshot_duration_seconds_count")
	var sv, written float64
	if err := poll(ctx, 25*time.Second, 500*time.Millisecond, func() (bool, error) {
		if m, err := e.Svc.Metrics(ctx); err == nil {
			sv, written = m.Sum("snapshot_version"), m.Sum("snapshot_duration_seconds_count")
		}
		return sv >= sv0+3 && written >= written0+3, nil
	}); err != nil {
		return fmt.Errorf("шаг 1: за 25 секунд snapshot_version вырос с %v до %v, snapshot_duration_seconds_count с %v до %v; ожидался рост обоих на 3", sv0, sv, written0, written)
	}
	// Шаг 2: остановка, порча последней версии
	defer e.ensureApp(ctx)
	if err := e.stopApp(ctx); err != nil {
		return fmt.Errorf("шаг 2: %w", err)
	}
	sd, err := e.readSnapshots(ctx)
	if err != nil {
		return fmt.Errorf("шаг 2: %w", err)
	}
	if len(sd.Versions) < 2 {
		return fmt.Errorf("шаг 2: версий с манифестом %v, нужно не меньше двух", sd.Versions)
	}
	n, p := sd.Versions[len(sd.Versions)-1], sd.Versions[len(sd.Versions)-2]
	end, err := e.Broker.EndOffsets(ctx, ports.TopicUpdated, ports.TopicPartitions)
	if err != nil {
		return err
	}
	for _, v := range []int64{n, p} {
		if !snapshot.OffsetsEqual(sd.Manifests[v], end) {
			return fmt.Errorf("шаг 2: kafka_offsets версии %d равны %v, конечные offset топика %v", v, sd.Manifests[v].KafkaOffsets, end)
		}
	}
	dir := strconv.FormatInt(n, 10)
	target := snapshot.Largest(sd.Manifests[n], sd.Files[dir])
	content := sd.Files[dir][target]
	if target == "" || strings.ContainsAny(target, "'/\\ ") {
		return fmt.Errorf("шаг 2: в версии %d нет непустого файла партиции с простым именем", n)
	}
	off := len(content) / 2
	if err := e.Snapshots.Put(ctx, dir, target, off, content[off]^0xFF); err != nil {
		return fmt.Errorf("шаг 2: порча файла %s версии %d: %w", target, n, err)
	}
	// Шаг 3: событие, пока сервис остановлен
	if _, err := e.publishWeight(ctx, a, 3, 5.5); err != nil {
		return err
	}
	// Шаг 4: запуск и проверки сразу после готовности
	if err := e.startApp(ctx, false); err != nil {
		return fmt.Errorf("шаг 4: %w", err)
	}
	if _, err := e.expectState(ctx, a, 3, weightCells(a, 5.5), ""); err != nil {
		return err
	}
	if err := e.expectSpecials(ctx); err != nil {
		return fmt.Errorf("особые артикулы: %w", err)
	}
	m, err := e.Svc.Metrics(ctx)
	if err != nil {
		return err
	}
	if err := expectAbsolute(m, "snapshot_load_total", "result", map[string]float64{"crc_mismatch": 1, "ok": 1, "missing": 0, "schema_mismatch": 0}); err != nil {
		return err
	}
	if err := expectAbsolute(m, "consumer_events_total", "result", map[string]float64{"applied": 1, "duplicate": 0, "stale": 0, "error": 0}, "topic", ports.TopicUpdated); err != nil {
		return err
	}
	for v, res := range map[int64]string{n: "crc_mismatch", p: "ok"} {
		if err := e.waitLog(ctx, 5*time.Second, "snapshot_loaded", func(rec map[string]any) bool {
			rv, ok := rec["version"].(float64)
			return ok && int64(rv) == v && rec["result"] == res
		}); err != nil {
			return fmt.Errorf("в логе нет записи snapshot_loaded с version: %d и result: %s: %w", v, res, err)
		}
	}
	// Новая версия больше испорченной и проходит проверки раздела 7
	newer := func() error {
		m, err := e.Svc.Metrics(ctx)
		if err != nil {
			return err
		}
		next := int64(m.Sum("snapshot_version"))
		if next <= n {
			return fmt.Errorf("snapshot_version равен %d", next)
		}
		cur, err := e.readSnapshots(ctx)
		if err != nil {
			return err
		}
		return checkManifest(cur, next, e.Variant.Parts, e.rows)
	}
	var lastErr error
	if err := poll(ctx, 15*time.Second, 500*time.Millisecond, func() (bool, error) {
		lastErr = newer()
		return lastErr == nil, nil
	}); err != nil {
		return fmt.Errorf("за 15 секунд после готовности не появилась версия снапшота больше %d с манифестом по разделу 7: %w", n, lastErr)
	}
	return nil
}
