package contract

// Остановка и запуск сервиса и каталог снапшотов: сценарии 18, 23 и 25.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"example.com/card-attrs/checks/internal/domain/snapshot"
	"example.com/card-attrs/checks/internal/ports"
)

// stopApp останавливает app, затем core, чтобы после запуска проверялась
// загрузка снапшота, а не память живого ядра. Шлюз должен завершиться сам за
// 10 секунд.
func (e *Env) stopApp(ctx context.Context) error {
	start := time.Now()
	if err := e.Containers.Stop(ctx, "app", 12*time.Second); err != nil {
		return err
	}
	took := time.Since(start)
	code, err := e.Containers.ExitCode(ctx, "app")
	if err != nil {
		return err
	}
	if took > stopWithin+time.Second || code == 137 {
		return fmt.Errorf("сервис останавливался %.1f с, код завершения %d; на SIGTERM ожидалось завершение не дольше %v", took.Seconds(), code, stopWithin)
	}
	return e.Containers.Stop(ctx, "core", 12*time.Second)
}

// startApp запускает core, затем app, и ждёт готовности. strict включает
// шаг 5 сценария 18: до готовности допустимы только отказ соединения и 503.
func (e *Env) startApp(ctx context.Context, strict bool) error {
	if err := e.Containers.Start(ctx, "core"); err != nil {
		return err
	}
	if err := e.Containers.Start(ctx, "app"); err != nil {
		return err
	}
	probe, _ := json.Marshal(map[string]any{"articles": []int64{30000353}})
	batchOK := false
	last := "нет ответа"
	var violation error
	err := poll(ctx, readyWithin, 200*time.Millisecond, func() (bool, error) {
		if strict {
			r, err := e.Svc.Post(ctx, ports.BatchRoute, probe, nil)
			if err == nil {
				code, _ := e.Svc.ErrorCode(r.Body)
				switch {
				case r.Status == 200:
					batchOK = true
				case r.Status == 503 && code == "not_ready":
				default:
					violation = fmt.Errorf("до готовности батч ответил кодом %d %q; допустимы отказ соединения и 503 not_ready", r.Status, code)
				}
			}
		}
		st, h, err := e.Svc.Health(ctx)
		switch {
		case err != nil:
			last = "отказ соединения"
		case st == 200:
			return true, nil
		case st == 503 && h.Status == "loading":
			last = "503 loading"
			if batchOK {
				violation = errors.New("батч ответил 200, пока /health отвечал 503 loading")
			}
		default:
			last = fmt.Sprintf("код %d, status %q", st, h.Status)
			violation = fmt.Errorf("до готовности /health ответил: %s; допустимы отказ соединения и 503 loading", last)
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("готовность после start app: %w, последний ответ /health: %s", err, last)
	}
	return violation
}

// ensureApp возвращает app в работу после упавшего сценария с остановкой.
func (e *Env) ensureApp(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 70*time.Second)
	defer cancel()
	if st, _, err := e.Svc.Health(ctx); err == nil && st == 200 {
		return
	}
	_ = e.startApp(ctx, false) // уборка после упавшего сценария, его ошибка уже в отчёте
}

// removeToxic снимает toxic после сценария. Ошибку некуда вернуть, а
// оставшийся toxic снимет Ready следующего прогона.
func (e *Env) removeToxic(ctx context.Context, name string) {
	_ = e.Faults.Delete(context.WithoutCancel(ctx), name)
}

// readSnapshots читает каталог снапшотов целиком.
func (e *Env) readSnapshots(ctx context.Context) (*snapshot.Dir, error) {
	tree, err := e.Snapshots.Tree(ctx)
	if err != nil {
		return nil, err
	}
	return snapshot.NewDir(tree)
}

// checkManifest проверяет версию v по контракту, раздел 7: поля манифеста,
// число файлов, CRC-32 и сумму rows.
func checkManifest(sd *snapshot.Dir, v int64, partitions, rows int) error {
	m, ok := sd.Manifests[v]
	if !ok {
		return fmt.Errorf("версия %d: манифеста нет", v)
	}
	if m.Version != v {
		return fmt.Errorf("версия %d: в манифесте version %d", v, m.Version)
	}
	if m.SchemaHash == "" {
		return fmt.Errorf("версия %d: пустой schema_hash", v)
	}
	if _, err := time.Parse(time.RFC3339Nano, m.CreatedAt); err != nil {
		return fmt.Errorf("версия %d: created_at %q не в формате RFC 3339", v, m.CreatedAt)
	}
	for p := range ports.TopicPartitions {
		if _, ok := m.KafkaOffsets[strconv.Itoa(p)]; !ok {
			return fmt.Errorf("версия %d: в kafka_offsets нет партиции %d: %v", v, p, m.KafkaOffsets)
		}
	}
	if len(m.Files) != partitions {
		return fmt.Errorf("версия %d: в files %d файлов, ожидалось PARTITIONS = %d", v, len(m.Files), partitions)
	}
	total := int64(0)
	seen := map[string]bool{}
	for _, f := range m.Files {
		if f.Name == "" || seen[f.Name] {
			return fmt.Errorf("версия %d: пустое или повторное имя файла %q", v, f.Name)
		}
		seen[f.Name] = true
		b, ok := sd.File(v, f.Name)
		if !ok {
			return fmt.Errorf("версия %d: файла %s из манифеста нет в каталоге", v, f.Name)
		}
		if got := snapshot.CRC32(b); got != f.CRC32 {
			return fmt.Errorf("версия %d: CRC-32 файла %s равен %s, в манифесте %q", v, f.Name, got, f.CRC32)
		}
		if f.Rows == nil || *f.Rows < 0 {
			return fmt.Errorf("версия %d: у файла %s нет rows", v, f.Name)
		}
		total += *f.Rows
	}
	if total != int64(rows) {
		return fmt.Errorf("версия %d: сумма rows %d, артикулов в модели скрипта %d", v, total, rows)
	}
	return nil
}
