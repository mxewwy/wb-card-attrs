// Package bootstrap загружает датасет из файла JSONL, если у ядра нет
// пригодного снапшота (контракт, раздел 1.1). Строка файла это тело события
// CardUpdated, она проходит тот же разбор и нормализацию, что и события топика.
package bootstrap

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"example.com/card-attrs/gateway/internal/domain/apply"
	"example.com/card-attrs/gateway/internal/domain/catalog"
	"example.com/card-attrs/gateway/internal/domain/event"
	"example.com/card-attrs/gateway/internal/domain/normalize"
	"example.com/card-attrs/gateway/internal/ports"
)

// maxLineBytes ограничивает длину строки файла.
const maxLineBytes = 4 << 20

// Result подводит итог загрузки файла.
type Result struct {
	Lines   int // непустых строк в файле
	Applied int // строк, попавших в датасет
	Skipped int // строк, не прошедших схему или проигравших по версии
	Rows    int // артикулов, видимых читателю после загрузки
}

// Load читает файл и потоком передаёт строки ядру вызовом Bootstrap. Строка не
// по схеме пропускается с записью в лог, без DLQ. onCells вызывается для
// карточек, прошедших решение по версии, ради normalize_cells_total.
func Load(ctx context.Context, core ports.Core, path string, n *normalize.Normalizer, onCells func([]catalog.Cell)) (Result, error) {
	f, err := os.Open(path)
	if err != nil {
		return Result{}, err
	}
	defer f.Close()
	var res Result
	var rows []*catalog.Row // в метрику идут только строки, применённые ядром
	resp, err := core.Bootstrap(ctx, func(send func(*catalog.Row) error) error {
		var rerr error
		res, rerr = Read(ctx, f, n, func(r *catalog.Row) error {
			rows = append(rows, r)
			return send(r)
		})
		return rerr
	})
	if err != nil {
		return res, err
	}
	rejected := make(map[uint32]bool, len(resp.Rejected))
	for _, p := range resp.Rejected {
		rejected[p] = true
	}
	for p, r := range rows {
		if !r.Deleted && !rejected[uint32(p)] {
			onCells(r.Cells)
		}
	}
	res.Applied, res.Rows = int(resp.Applied), int(resp.Rows)
	res.Skipped += len(resp.Rejected)
	return res, nil
}

// Read разбирает и нормализует строки r и передаёт их в emit по порядку.
// Из ctx берётся только логгер: отмену видит emit.
// В итоге заполнены Lines (непустые строки) и Skipped (не по схеме).
func Read(ctx context.Context, r io.Reader, n *normalize.Normalizer, emit func(*catalog.Row) error) (Result, error) {
	var res Result
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), maxLineBytes)
	for line := 1; sc.Scan(); line++ {
		body := bytes.TrimSpace(sc.Bytes())
		if len(body) == 0 {
			continue
		}
		res.Lines++
		ev, err := event.Parse(body)
		if err != nil {
			res.Skipped++
			reason := ""
			if pe, ok := errors.AsType[*event.ParseError](err); ok {
				reason = pe.Reason
			}
			ports.Logger(ctx).Warn("bootstrap line skipped", "event", "bootstrap", "line", line, "reason", reason, "err", err.Error())
			continue
		}
		if err := emit(apply.Row(ev, n)); err != nil {
			return res, err
		}
	}
	if err := sc.Err(); err != nil {
		return res, fmt.Errorf("bootstrap: %w", err)
	}
	return res, nil
}
