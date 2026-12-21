package localfs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadVariant(t *testing.T) {
	// Файл вариантов стартового репозитория
	v, err := LoadVariant("../../../../api/variants.json", 1)
	if err != nil || v.ID != 1 || v.BatchMax == 0 || v.Parts == 0 || v.Keep == 0 {
		t.Fatalf("%+v %v", v, err)
	}
	if _, err := LoadVariant("../../../../api/variants.json", 99); err == nil {
		t.Fatal("несуществующий вариант")
	}
	bad := filepath.Join(t.TempDir(), "v.json")
	_ = os.WriteFile(bad, []byte(`{"variants":[{"id":1,"resolve_specs_first":"country"}]}`), 0o644)
	if _, err := LoadVariant(bad, 1); err == nil {
		t.Fatal("неизвестный ключ с переопределением")
	}
}

func TestWriteFileAndSnapshotDir(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "a", "b", "f.jsonl")
	if err := WriteFile(p, []byte("x\n")); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(p); string(b) != "x\n" {
		t.Fatalf("%q", b)
	}
	snap := filepath.Join(dir, "snap")
	_ = os.MkdirAll(filepath.Join(snap, "1"), 0o755)
	_ = os.WriteFile(filepath.Join(snap, "1", "p0"), []byte("abc"), 0o644)
	d := SnapshotDir(snap)
	if err := d.Put(t.Context(), "1", "p0", 1, 'X'); err != nil {
		t.Fatal(err)
	}
	tree, err := d.Tree(t.Context())
	if err != nil || string(tree["1"]["p0"]) != "aXc" {
		t.Fatalf("%v %v", tree, err)
	}
	if tree, err := SnapshotDir(filepath.Join(dir, "нет")).Tree(t.Context()); err != nil || len(tree) != 0 {
		t.Fatalf("отсутствующий каталог: %v %v", tree, err)
	}
}
