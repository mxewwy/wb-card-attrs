package protocol

import (
	"context"
	"strings"
	"testing"

	"example.com/card-attrs/checks/internal/adapters/localfs"
	"example.com/card-attrs/internal/coretest"
	corev1 "example.com/card-attrs/proto/core/v1"
)

// TestDoubleFollowsProtocol прогоняет на двойнике проверку make corecheck,
// чтобы тесты шлюза шли против того же поведения ядра.
func TestDoubleFollowsProtocol(t *testing.T) {
	dir := t.TempDir()
	core := coretest.Start(t, dir)
	var out strings.Builder
	res := Run(t.Context(), Config{
		Client: corev1.NewCoreClient(core.Conn), Partitions: 16, Keep: 3,
		Files:   localfs.SnapshotDir(dir),
		Restart: func(context.Context) error { core.Restart(); return nil },
	}, nil, 0, &out)
	t.Log("\n" + out.String())
	if res.Failed > 0 || res.Skipped > 0 {
		t.Fatalf("corecheck на двойнике: пройдено %d, не пройдено %d, пропущено %d", res.Passed, res.Failed, res.Skipped)
	}
}
