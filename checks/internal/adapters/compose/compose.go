// Package compose управляет проверочным окружением docker compose: читает лог
// app, останавливает и запускает контейнеры. Том снапшотов читается через
// служебный контейнер snaptool, потому что в образе ядра может не быть ни
// оболочки, ни tar.
package compose

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/ports"
)

// Compose собирает окружение из базового compose-файла и overlay.
type Compose struct {
	Files []string
}

var (
	_ ports.Containers = Compose{}
	_ ports.Snapshots  = Compose{}
)

// Args возвращает аргументы docker для команды compose.
func (c Compose) Args(args ...string) []string {
	full := []string{"compose"}
	for _, f := range c.Files {
		full = append(full, "-f", f)
	}
	return append(full, args...)
}

// Out выполняет docker compose и возвращает stdout; stderr попадает в ошибку.
func (c Compose) Out(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "docker", c.Args(args...)...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	cmd.WaitDelay = 5 * time.Second // дочерний процесс плагина compose не должен держать сценарий после таймаута
	if err := cmd.Run(); err != nil {
		return out.Bytes(), fmt.Errorf("docker compose %s: %w: %.300s", strings.Join(args, " "), err, bytes.TrimSpace(errb.Bytes()))
	}
	return out.Bytes(), nil
}

// Records читает лог контейнера app и возвращает записи JSON с заданным event.
func (c Compose) Records(ctx context.Context, event string) ([]map[string]any, error) {
	out, err := c.Out(ctx, "logs", "--no-log-prefix", "--no-color", "app")
	if err != nil {
		return nil, err
	}
	return LogRecords(out, event), nil
}

// LogRecords возвращает записи JSON лога с заданным event.
func LogRecords(out []byte, event string) []map[string]any {
	var recs []map[string]any
	for line := range bytes.SplitSeq(out, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var rec map[string]any
		if json.Unmarshal(line, &rec) != nil {
			continue
		}
		if rec["event"] == event {
			recs = append(recs, rec)
		}
	}
	return recs
}

func (c Compose) Stop(ctx context.Context, service string, grace time.Duration) error {
	args := []string{"stop"}
	if grace > 0 {
		args = append(args, "-t", strconv.Itoa(int(grace/time.Second)))
	}
	_, err := c.Out(ctx, append(args, service)...)
	return err
}

func (c Compose) Start(ctx context.Context, service string) error {
	_, err := c.Out(ctx, "start", service)
	return err
}

// StartedAt возвращает время запуска контейнера сервиса по docker inspect.
func (c Compose) StartedAt(ctx context.Context, service string) (string, error) {
	return c.inspect(ctx, service, "{{.State.StartedAt}}", "-q")
}

// ExitCode возвращает код завершения остановленного контейнера сервиса.
func (c Compose) ExitCode(ctx context.Context, service string) (int, error) {
	out, err := c.inspect(ctx, service, "{{.State.ExitCode}}", "-a", "-q")
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(out)
}

func (c Compose) inspect(ctx context.Context, service, format string, ps ...string) (string, error) {
	id, err := c.Out(ctx, append(append([]string{"ps"}, ps...), service)...)
	if err != nil {
		return "", err
	}
	cid := strings.TrimSpace(string(id))
	if cid == "" {
		return "", fmt.Errorf("контейнер %s не найден", service)
	}
	out, err := exec.CommandContext(ctx, "docker", "inspect", "-f", format, cid).Output()
	if err != nil {
		return "", fmt.Errorf("docker inspect %s: %w", service, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// Restart перезапускает контейнер core с паузой на SIGTERM до 12 секунд; том
// снапшотов сохраняется.
func (c Compose) Restart(ctx context.Context) error {
	if err := c.Stop(ctx, "core", 12*time.Second); err != nil {
		return err
	}
	return c.Start(ctx, "core")
}
