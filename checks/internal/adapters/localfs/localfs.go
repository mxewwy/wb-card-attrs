// Package localfs читает и пишет файлы на машине проверки: варианты кейса, файл
// бутстрапа и каталог снапшотов локального ядра.
package localfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"example.com/card-attrs/checks/internal/ports"
	"example.com/card-attrs/internal/dataset"
)

// LoadVariant читает вариант кейса id из файла вариантов (api/variants.json).
func LoadVariant(file string, id int) (ports.Variant, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return ports.Variant{}, err
	}
	var doc struct {
		Variants []ports.Variant `json:"variants"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return ports.Variant{}, err
	}
	for _, v := range doc.Variants {
		if v.ID == id {
			if v.Override != dataset.KeyWeight && v.Override != dataset.KeyItems {
				return v, fmt.Errorf("вариант %d: неизвестный ключ с переопределением %q", id, v.Override)
			}
			return v, nil
		}
	}
	return ports.Variant{}, fmt.Errorf("вариант %d не найден в %s", id, file)
}

// WriteFile записывает файл, создавая каталоги по пути.
func WriteFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o666)
}

// SnapshotDir читает каталог снапшотов на этой машине.
type SnapshotDir string

var _ ports.Snapshots = SnapshotDir("")

func (d SnapshotDir) Tree(context.Context) (map[string]map[string][]byte, error) {
	out := map[string]map[string][]byte{}
	entries, err := os.ReadDir(string(d))
	if errors.Is(err, os.ErrNotExist) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		files, err := os.ReadDir(filepath.Join(string(d), e.Name()))
		if err != nil {
			return nil, err
		}
		out[e.Name()] = map[string][]byte{}
		for _, f := range files {
			if f.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join(string(d), e.Name(), f.Name()))
			if err != nil {
				return nil, err
			}
			out[e.Name()][f.Name()] = data
		}
	}
	return out, nil
}

func (d SnapshotDir) Put(_ context.Context, dir, name string, off int, b byte) error {
	f, err := os.OpenFile(filepath.Join(string(d), dir, name), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteAt([]byte{b}, int64(off))
	return err
}
