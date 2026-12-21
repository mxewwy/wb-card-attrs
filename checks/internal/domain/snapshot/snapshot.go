// Package snapshot разбирает каталог снапшотов для обеих
// проверок (контракт, раздел 7). Правила проверки манифеста лежат в сценариях.
package snapshot

import (
	"encoding/json"
	"fmt"
	"hash/crc32"
	"slices"
	"strconv"
)

const ManifestName = "manifest.json"

// File описывает элемент files манифеста.
type File struct {
	Name  string `json:"name"`
	CRC32 string `json:"crc32"`
	Rows  *int64 `json:"rows"`
}

// Manifest повторяет manifest.json версии снапшота.
type Manifest struct {
	Version      int64            `json:"version"`
	SchemaHash   string           `json:"schema_hash"`
	CreatedAt    string           `json:"created_at"`
	KafkaOffsets map[string]int64 `json:"kafka_offsets"`
	Files        []File           `json:"files"`
}

// ParseManifest разбирает manifest.json.
func ParseManifest(b []byte) (Manifest, error) {
	var m Manifest
	err := json.Unmarshal(b, &m)
	return m, err
}

// Version разбирает имя каталога версии: целое десятичное число без ведущих
// нулей, начиная с 1.
func Version(name string) (int64, bool) {
	v, err := strconv.ParseInt(name, 10, 64)
	if err != nil || v < 1 || strconv.FormatInt(v, 10) != name {
		return 0, false
	}
	return v, true
}

// CRC32 возвращает CRC-32 (IEEE) файла в виде манифеста: восемь hex-цифр.
func CRC32(b []byte) string { return fmt.Sprintf("%08x", crc32.ChecksumIEEE(b)) }

// OffsetsEqual сравнивает kafka_offsets манифеста с конечными offset топика.
func OffsetsEqual(m Manifest, end map[int]int64) bool {
	if len(m.KafkaOffsets) != len(end) {
		return false
	}
	for p, off := range end {
		if got, ok := m.KafkaOffsets[strconv.Itoa(p)]; !ok || got != off {
			return false
		}
	}
	return true
}

// Largest возвращает самый большой непустой файл версии из files манифеста:
// его портят сценарии отката, порча файла вне манифеста откат не проверяет.
func Largest(m Manifest, files map[string][]byte) string {
	name, size := "", 0
	for _, f := range m.Files {
		if b := files[f.Name]; len(b) > size {
			name, size = f.Name, len(b)
		}
	}
	return name
}

// Dir хранит каталог снапшотов, прочитанный целиком.
type Dir struct {
	Files     map[string]map[string][]byte // каталог версии → имя файла → содержимое
	Manifests map[int64]Manifest
	Versions  []int64 // версии с манифестом по возрастанию
}

// NewDir собирает каталог из каталогов верхнего уровня с их файлами.
func NewDir(tree map[string]map[string][]byte) (*Dir, error) {
	d := &Dir{Files: tree, Manifests: map[int64]Manifest{}}
	for dir, files := range tree {
		b, ok := files[ManifestName]
		if !ok {
			continue
		}
		v, ok := Version(dir)
		if !ok {
			return nil, fmt.Errorf("каталог версии %q: имя должно быть целым без ведущих нулей, начиная с 1", dir)
		}
		m, err := ParseManifest(b)
		if err != nil {
			return nil, fmt.Errorf("манифест версии %d не разбирается: %w", v, err)
		}
		d.Manifests[v] = m
		d.Versions = append(d.Versions, v)
	}
	slices.Sort(d.Versions)
	return d, nil
}

// File возвращает файл name версии v.
func (d *Dir) File(v int64, name string) ([]byte, bool) {
	b, ok := d.Files[strconv.FormatInt(v, 10)][name]
	return b, ok
}
