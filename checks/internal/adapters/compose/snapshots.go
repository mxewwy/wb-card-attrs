package compose

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
)

// snaptool запускается в каталоге снапшотов (working_dir в compose).
func (c Compose) snaptool(ctx context.Context, args ...string) ([]byte, error) {
	return c.Out(ctx, append([]string{"--profile", "tools", "run", "--rm", "-T", "--no-deps", "snaptool"}, args...)...)
}

// Tree читает каталог снапшотов tar через snaptool. Ошибка tar возвращается и
// при непустом выводе: архив может быть неполным, сценарии повторяют чтение сами.
func (c Compose) Tree(ctx context.Context) (map[string]map[string][]byte, error) {
	data, err := c.snaptool(ctx, "tar", "-cf", "-", ".")
	if err != nil {
		return nil, err
	}
	return TreeOf(data)
}

// TreeOf разбирает tar каталога снапшотов в каталоги верхнего уровня с их
// файлами; вложенные каталоги и файлы верхнего уровня пропускаются.
func TreeOf(data []byte) (map[string]map[string][]byte, error) {
	out := map[string]map[string][]byte{}
	tr := tar.NewReader(bytes.NewReader(data))
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("tar каталога снапшотов: %w", err)
		}
		parts := strings.Split(strings.Trim(path.Clean(h.Name), "/"), "/")
		dir := parts[0]
		switch {
		case h.Typeflag == tar.TypeDir && len(parts) == 1 && dir != ".":
		case h.Typeflag == tar.TypeReg && len(parts) == 2:
		default:
			continue
		}
		if out[dir] == nil {
			out[dir] = map[string][]byte{}
		}
		if h.Typeflag == tar.TypeReg {
			if out[dir][parts[1]], err = io.ReadAll(tr); err != nil {
				return nil, fmt.Errorf("tar каталога снапшотов: %w", err)
			}
		}
	}
}

// Put заменяет байт файла dir/name, не меняя длину: порча файла версии в
// сценарии 23 и в snapshot_corrupted проверки ядра.
func (c Compose) Put(ctx context.Context, dir, name string, off int, b byte) error {
	if strings.ContainsAny(dir+name, "/'\\ ") {
		return fmt.Errorf("недопустимое имя файла %s/%s", dir, name)
	}
	script := fmt.Sprintf(`printf '\%03o' | dd of=%s/%s bs=1 seek=%d count=1 conv=notrunc 2>/dev/null`, b, dir, name, off)
	_, err := c.snaptool(ctx, "sh", "-c", script)
	return err
}
