package logx

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"example.com/card-attrs/gateway/internal/ports"
)

func lines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("строка лога не JSON: %q", line)
		}
		out = append(out, rec)
	}
	return out
}

func TestRequiredFields(t *testing.T) {
	var buf bytes.Buffer
	log := New(&buf, "info")
	log.Info("batch served", "event", ports.EventBatch, "request_id", "check-123", "articles", 10)
	log.Warn("no explicit event")
	log.With("event", ports.EventDLQ).Error("to dlq", "reason", "invalid_json")
	log.Debug("hidden at info")

	recs := lines(t, &buf)
	if len(recs) != 3 {
		t.Fatalf("записей %d, ожидалось 3", len(recs))
	}
	for i, rec := range recs {
		for _, field := range []string{"ts", "level", "msg", "event"} {
			if _, ok := rec[field]; !ok {
				t.Errorf("запись %d без поля %s: %v", i, field, rec)
			}
		}
		if _, err := time.Parse(time.RFC3339Nano, rec["ts"].(string)); err != nil {
			t.Errorf("ts не RFC 3339: %v", rec["ts"])
		}
		if _, ok := rec["time"]; ok {
			t.Error("поле time должно называться ts")
		}
	}
	if recs[0]["event"] != "batch" || recs[0]["request_id"] != "check-123" || recs[0]["level"] != "info" || recs[0]["articles"] != 10.0 {
		t.Errorf("запись batch: %v", recs[0])
	}
	if recs[1]["event"] != "service" || recs[1]["level"] != "warn" {
		t.Errorf("запись без event: %v", recs[1])
	}
	if recs[2]["event"] != "dlq" || recs[2]["level"] != "error" {
		t.Errorf("запись с event из With: %v", recs[2])
	}
	if strings.Count(buf.String(), `"event"`) != 3 {
		t.Error("поле event не должно дублироваться")
	}
}

func TestLevel(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, "debug").Debug("visible")
	if len(lines(t, &buf)) != 1 {
		t.Error("при LOG_LEVEL=debug записи debug видны")
	}
	buf.Reset()
	log := New(&buf, "что-то")
	log.Debug("hidden")
	log.Info("visible")
	if len(lines(t, &buf)) != 1 {
		t.Error("неизвестный уровень означает info")
	}
}
