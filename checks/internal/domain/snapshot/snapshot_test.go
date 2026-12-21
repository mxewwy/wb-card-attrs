package snapshot

import "testing"

func TestVersion(t *testing.T) {
	for name, want := range map[string]bool{"1": true, "17": true, "0": false, "007": false, "-1": false, "x": false, "": false} {
		if _, ok := Version(name); ok != want {
			t.Errorf("%q: %v", name, ok)
		}
	}
}

func TestNewDir(t *testing.T) {
	d, err := NewDir(map[string]map[string][]byte{
		"2":   {ManifestName: []byte(`{"version":2,"kafka_offsets":{"0":5},"files":[{"name":"p0","crc32":"00000000","rows":1}]}`), "p0": []byte("x")},
		"1":   {ManifestName: []byte(`{"version":1}`)},
		"3":   {"p0": []byte("без манифеста")},
		"tmp": {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if b, ok := d.File(2, "p0"); len(d.Versions) != 2 || d.Versions[0] != 1 || d.Versions[1] != 2 || *d.Manifests[2].Files[0].Rows != 1 || !ok || string(b) != "x" {
		t.Fatalf("%+v", d)
	}
	if !OffsetsEqual(d.Manifests[2], map[int]int64{0: 5}) || OffsetsEqual(d.Manifests[2], map[int]int64{0: 5, 1: 0}) {
		t.Fatal("OffsetsEqual")
	}
	if _, err := NewDir(map[string]map[string][]byte{"01": {ManifestName: []byte(`{}`)}}); err == nil {
		t.Fatal("имя версии с ведущим нулём")
	}
	if _, err := NewDir(map[string]map[string][]byte{"1": {ManifestName: []byte(`{`)}}); err == nil {
		t.Fatal("манифест не JSON")
	}
	if CRC32([]byte("x")) != "8cdc1683" {
		t.Fatal(CRC32([]byte("x")))
	}
}
