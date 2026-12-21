package event

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const valid = `{"event_id":"7f3a1c9e-4b2d-4e0f-9a10-b2e4d47b0f66","schema_version":1,"article":30000301,"version":2,"occurred_at":"2026-01-15T10:41:08Z",
"specs":[{"name":"Цвет","value":"чёрный"},{"name":"Штук в упаковке","value":"9 шт"}],
"spec_groups":[{"title":"Основное","specs":[{"name":"Страна-изготовитель","value":"Турция"}]},
{"title":"Размеры и масса","specs":[{"name":"Масса с упаковкой","value":"7.5 кг"}]}]}`

func TestParseValid(t *testing.T) {
	ev, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if ev.EventID != "7f3a1c9e-4b2d-4e0f-9a10-b2e4d47b0f66" || ev.SchemaVersion != 1 || ev.Article != 30000301 || ev.Version != 2 || ev.Deleted {
		t.Errorf("поля события: %+v", ev)
	}
	if !ev.OccurredAt.Equal(time.Date(2026, 1, 15, 10, 41, 8, 0, time.UTC)) {
		t.Errorf("occurred_at: %v", ev.OccurredAt)
	}
	if len(ev.Card.Specs) != 2 || ev.Card.Specs[1].Value != "9 шт" {
		t.Errorf("specs: %+v", ev.Card.Specs)
	}
	if len(ev.Card.SpecGroups) != 2 || ev.Card.SpecGroups[1].Title != "Размеры и масса" || ev.Card.SpecGroups[1].Specs[0].Value != "7.5 кг" {
		t.Errorf("spec_groups: %+v", ev.Card.SpecGroups)
	}
}

func TestParseSchemaVersions(t *testing.T) {
	base := `"event_id":"e","article":30000342,"version":2,"occurred_at":"2026-01-15T10:41:10.5+03:00"`
	cases := []struct {
		name    string
		body    string
		deleted bool
	}{
		{"версия 1 игнорирует deleted", `{"schema_version":1,"deleted":true,` + base + `}`, false},
		{"версия 1 игнорирует deleted любого типа", `{"schema_version":1,"deleted":"yes",` + base + `}`, false},
		{"версия 2 с deleted true", `{"schema_version":2,"deleted":true,` + base + `}`, true},
		{"версия 2 с deleted false", `{"schema_version":2,"deleted":false,` + base + `}`, false},
		{"версия 2 без deleted", `{"schema_version":2,` + base + `}`, false},
		{"целое в виде 2.0", `{"schema_version":2.0,"deleted":true,` + base + `}`, true},
		{"неизвестные поля игнорируются", `{"schema_version":1,"extra":{"a":[1]},` + base + `}`, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev, err := Parse([]byte(c.body))
			if err != nil {
				t.Fatal(err)
			}
			if ev.Deleted != c.deleted {
				t.Errorf("deleted = %v, ожидалось %v", ev.Deleted, c.deleted)
			}
			if len(ev.Card.Specs) != 0 || len(ev.Card.SpecGroups) != 0 {
				t.Errorf("отсутствующие specs и spec_groups должны быть пустыми: %+v", ev.Card)
			}
			if ev.OccurredAt.UnixMilli() != time.Date(2026, 1, 15, 7, 41, 10, 5e8, time.UTC).UnixMilli() {
				t.Errorf("occurred_at со смещением: %v", ev.OccurredAt)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	rest := `"event_id":"e","article":30000331,"version":2,"occurred_at":"2026-01-15T10:41:08Z"`
	cases := []struct {
		name   string
		body   string
		reason string
	}{
		{"обрезанный JSON", `{"event_id": "x"`, ReasonInvalidJSON},
		{"пустое тело", ``, ReasonInvalidJSON},
		{"массив", `[1,2]`, ReasonInvalidJSON},
		{"null", `null`, ReasonInvalidJSON},
		{"строка", `"event"`, ReasonInvalidJSON},
		{"мусор после объекта", `{"schema_version":1,` + rest + `} x`, ReasonInvalidJSON},
		{"schema_version 3", `{"schema_version":3,` + rest + `}`, ReasonUnknownSchemaVersion},
		{"schema_version 0 и другие нарушения", `{"schema_version":0,"article":"abc"}`, ReasonUnknownSchemaVersion},
		{"нет schema_version", `{` + rest + `}`, ReasonSchemaViolation},
		{"schema_version строкой", `{"schema_version":"1",` + rest + `}`, ReasonSchemaViolation},
		{"schema_version дробью", `{"schema_version":1.5,` + rest + `}`, ReasonSchemaViolation},
		{"article строкой", `{"schema_version":1,"event_id":"e","article":"abc","version":2,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"article 0", `{"schema_version":1,"event_id":"e","article":0,"version":2,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"article вне диапазона", `{"schema_version":1,"event_id":"e","article":1000000000,"version":2,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"нет article", `{"schema_version":1,"event_id":"e","version":2,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"version 0", `{"schema_version":1,"event_id":"e","article":1,"version":0,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"нет version", `{"schema_version":1,"event_id":"e","article":1,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"нет event_id", `{"schema_version":1,"article":1,"version":1,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"event_id числом", `{"schema_version":1,"event_id":7,"article":1,"version":1,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"event_id null", `{"schema_version":1,"event_id":null,"article":1,"version":1,"occurred_at":"2026-01-15T10:41:08Z"}`, ReasonSchemaViolation},
		{"нет occurred_at", `{"schema_version":1,"event_id":"e","article":1,"version":1}`, ReasonSchemaViolation},
		{"occurred_at не дата", `{"schema_version":1,"event_id":"e","article":1,"version":1,"occurred_at":"вчера"}`, ReasonSchemaViolation},
		{"occurred_at числом", `{"schema_version":1,"event_id":"e","article":1,"version":1,"occurred_at":5}`, ReasonSchemaViolation},
		{"deleted строкой в версии 2", `{"schema_version":2,"deleted":"yes",` + rest + `}`, ReasonSchemaViolation},
		{"specs не массив", `{"schema_version":1,"specs":{},` + rest + `}`, ReasonSchemaViolation},
		{"specs null", `{"schema_version":1,"specs":null,` + rest + `}`, ReasonSchemaViolation},
		{"характеристика без value", `{"schema_version":1,"specs":[{"name":"Цвет"}],` + rest + `}`, ReasonSchemaViolation},
		{"характеристика с пустым именем", `{"schema_version":1,"specs":[{"name":"","value":"x"}],` + rest + `}`, ReasonSchemaViolation},
		{"value числом", `{"schema_version":1,"specs":[{"name":"Вес","value":5}],` + rest + `}`, ReasonSchemaViolation},
		{"группа без specs", `{"schema_version":1,"spec_groups":[{"title":"g"}],` + rest + `}`, ReasonSchemaViolation},
		{"группа без имени", `{"schema_version":1,"spec_groups":[{"specs":[]}],` + rest + `}`, ReasonSchemaViolation},
		{"характеристика группы без имени", `{"schema_version":1,"spec_groups":[{"title":"g","specs":[{"value":"x"}]}],` + rest + `}`, ReasonSchemaViolation},
		{"spec_groups строкой", `{"schema_version":1,"spec_groups":"x",` + rest + `}`, ReasonSchemaViolation},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(c.body))
			pe, ok := errors.AsType[*ParseError](err)
			if !ok {
				t.Fatalf("ошибка %v, ожидался ParseError", err)
			}
			if pe.Reason != c.reason || pe.Error() == "" || errors.Unwrap(pe) == nil {
				t.Errorf("причина %q, ожидалась %q (%v)", pe.Reason, c.reason, pe)
			}
		})
	}
}

// Разбор держится семантики encoding/json v1: повтор поля берёт последнее
// значение, невалидный UTF-8 становится U+FFFD. На v2 такое сообщение ушло бы
// в DLQ как invalid_json.
func TestParseKeepsJSONv1Semantics(t *testing.T) {
	ev, err := Parse([]byte(`{"schema_version":1,"event_id":"e","article":30000301,"article":30000302,"version":2,"occurred_at":"2026-01-15T10:41:08Z"}`))
	if err != nil || ev.Article != 30000302 {
		t.Errorf("повтор article: %+v, %v", ev, err)
	}
	ev, err = Parse([]byte("{\"schema_version\":1,\"event_id\":\"e\",\"article\":30000301,\"version\":2,\"occurred_at\":\"2026-01-15T10:41:08Z\",\"specs\":[{\"name\":\"Цвет\",\"value\":\"\xffчёрный\"}]}"))
	if err != nil || len(ev.Card.Specs) != 1 || ev.Card.Specs[0].Value != "\uFFFDчёрный" {
		t.Errorf("невалидный UTF-8 в значении: %+v, %v", ev, err)
	}
}

func TestNewDeadLetter(t *testing.T) {
	payload := []byte(`{"event_id": "x"`)
	now := time.Date(2026, 1, 15, 13, 41, 6, 0, time.FixedZone("MSK", 3*3600))
	dl := NewDeadLetter(ReasonInvalidJSON, "card-events", 2, 17, []byte("30000331"), payload, errors.New("unexpected end of JSON input"), now)
	body, err := json.Marshal(dl)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got["reason"] != "invalid_json" || got["topic"] != "card-events" || got["partition"] != 2.0 || got["offset"] != 17.0 {
		t.Errorf("конверт: %v", got)
	}
	if got["failed_at"] != "2026-01-15T10:41:06Z" || got["key"] != "30000331" || got["error"] != "unexpected end of JSON input" {
		t.Errorf("конверт: %v", got)
	}
	raw, err := base64.StdEncoding.DecodeString(got["payload"].(string))
	if err != nil || string(raw) != string(payload) {
		t.Errorf("payload после base64: %q, %v", raw, err)
	}

	noKey, _ := json.Marshal(NewDeadLetter(ReasonSchemaViolation, "card-events", 0, 0, nil, payload, nil, now))
	var bare map[string]any
	if err := json.Unmarshal(noKey, &bare); err != nil {
		t.Fatal(err)
	}
	if _, ok := bare["key"]; ok {
		t.Error("без ключа сообщения поле key не пишется")
	}
	if _, ok := bare["error"]; ok {
		t.Error("без ошибки поле error не пишется")
	}
}

// Encode укладывает конверт в предел: небольшой конверт не меняется, у
// длинного обрезается тело, затем отбрасываются error и key.
func TestDeadLetterEncodeFitsLimit(t *testing.T) {
	now := time.Date(2026, 1, 15, 10, 41, 6, 0, time.UTC)
	small := NewDeadLetter(ReasonInvalidJSON, "card-events", 2, 17, []byte("30000331"), []byte(`{"event_id": "x"`), errors.New("unexpected end of JSON input"), now)
	full, _ := json.Marshal(small)
	got, err := small.Encode(1 << 20)
	if err != nil || string(got) != string(full) || strings.Contains(string(got), "payload_truncated") {
		t.Errorf("конверт в пределе изменён: %s, %v", got, err)
	}

	body := []byte(strings.Repeat("x", 3000))
	key := []byte(strings.Repeat("k", 500))
	dl := NewDeadLetter(ReasonInvalidJSON, "card-events", 0, 5, key, body, errors.New(strings.Repeat("e", 500)), now)
	for _, limit := range []int{4000, 2000, 1200, 700, 300} {
		got, err := dl.Encode(limit)
		if err != nil {
			t.Fatalf("предел %d: %v", limit, err)
		}
		if len(got) > limit {
			t.Errorf("предел %d: конверт %d байт", limit, len(got))
		}
		var env map[string]any
		if err := json.Unmarshal(got, &env); err != nil {
			t.Fatalf("предел %d: конверт не JSON: %v", limit, err)
		}
		payload, err := base64.StdEncoding.DecodeString(env["payload"].(string))
		if err != nil || !bytes.HasPrefix(body, payload) {
			t.Errorf("предел %d: payload не начало тела", limit)
		}
		if env["payload_truncated"] != true || env["payload_bytes"] != float64(len(body)) {
			t.Errorf("предел %d: нет признака обрезки: %v %v", limit, env["payload_truncated"], env["payload_bytes"])
		}
		for _, f := range []string{"reason", "topic", "partition", "offset", "payload", "failed_at"} {
			if _, ok := env[f]; !ok {
				t.Errorf("предел %d: нет обязательного поля %s", limit, f)
			}
		}
		t.Logf("предел %d: %d байт, payload %d байт, key %v, error %v", limit, len(got), len(payload), env["key"] != nil, env["error"] != nil)
	}
	if _, err := dl.Encode(50); err == nil {
		t.Error("предел меньше обязательных полей должен давать ошибку")
	}
}
