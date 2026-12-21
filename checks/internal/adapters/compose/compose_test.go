package compose

import (
	"archive/tar"
	"bytes"
	"slices"
	"testing"
)

func TestArgs(t *testing.T) {
	c := Compose{Files: []string{"deploy/docker-compose.yml", "deploy/docker-compose.chaos.yml"}}
	got := c.Args("stop", "-t", "12", "app")
	want := []string{"compose", "-f", "deploy/docker-compose.yml", "-f", "deploy/docker-compose.chaos.yml", "stop", "-t", "12", "app"}
	if !slices.Equal(got, want) {
		t.Fatalf("%v", got)
	}
}

func TestLogRecords(t *testing.T) {
	out := []byte("starting\n{\"event\":\"batch\",\"request_id\":\"check-123\"}\n{не json\n  {\"event\":\"dlq\",\"offset\":3}\n{\"event\":\"batch\"}\n")
	if recs := LogRecords(out, "batch"); len(recs) != 2 || recs[0]["request_id"] != "check-123" {
		t.Fatalf("%v", recs)
	}
	if recs := LogRecords(out, "dlq"); len(recs) != 1 || recs[0]["offset"] != 3.0 {
		t.Fatalf("%v", recs)
	}
}

func archive(t *testing.T, entries ...[2]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for _, e := range entries {
		h := &tar.Header{Name: e[0], Mode: 0o644, Size: int64(len(e[1])), Typeflag: tar.TypeReg}
		if e[0][len(e[0])-1] == '/' {
			h = &tar.Header{Name: e[0], Mode: 0o755, Typeflag: tar.TypeDir}
		}
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = w.Write([]byte(e[1]))
		}
	}
	_ = w.Close()
	return buf.Bytes()
}

func TestArchive(t *testing.T) {
	data := archive(t, [2]string{"./", ""}, [2]string{"./3/", ""}, [2]string{"./3/manifest.json", "{}"}, [2]string{"./3/part-000.bin", "abc"}, [2]string{"./4/", ""}, [2]string{"./top.txt", "x"})
	tree, err := TreeOf(data)
	if err != nil || string(tree["3"]["part-000.bin"]) != "abc" || len(tree["3"]) != 2 || tree["4"] == nil || len(tree["4"]) != 0 || len(tree) != 2 {
		t.Fatalf("%v %v", tree, err)
	}
	if _, err := TreeOf([]byte("не tar")); err == nil {
		t.Fatal("ожидалась ошибка архива")
	}
}

func TestPutRejectsNames(t *testing.T) {
	if err := (Compose{}).Put(t.Context(), "3", "a b", 0, 0); err == nil {
		t.Fatal("имя с пробелом")
	}
}
