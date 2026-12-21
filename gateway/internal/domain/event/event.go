// Package event разбирает CardUpdated по api/events.schema.json для топика и
// файла бутстрапа и собирает конверт DeadLetter. Схема проверяется вручную:
// она мала, а причины отказа нужны в порядке контракта, раздел 3.
package event

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"example.com/card-attrs/gateway/internal/domain/normalize"
)

// Причины отправки сообщения в DLQ.
const (
	ReasonInvalidJSON          = "invalid_json"
	ReasonSchemaViolation      = "schema_violation"
	ReasonUnknownSchemaVersion = "unknown_schema_version"
)

// Границы артикула по схеме событий и openapi.yaml.
const (
	MinArticle = 1
	MaxArticle = 999999999
)

// ParseError означает постоянную ошибку разбора; Reason уходит в DLQ.
type ParseError struct {
	Reason string
	Err    error
}

func (e *ParseError) Error() string { return e.Reason + ": " + e.Err.Error() }
func (e *ParseError) Unwrap() error { return e.Err }

// В CardUpdated поле Deleted заполняется только для
// schema_version 2; в версии 1 поле deleted игнорируется.
type CardUpdated struct {
	EventID       string
	SchemaVersion int
	Article       int64
	Version       int64
	OccurredAt    time.Time
	Deleted       bool
	Card          normalize.Card
}

type spec struct {
	Name  *string `json:"name"`
	Value *string `json:"value"`
}

type group struct {
	Title *string `json:"title"`
	Specs *[]spec `json:"specs"`
}

// Parse разбирает тело сообщения. Причины отказа идут в порядке контракта:
// invalid_json, unknown_schema_version, schema_violation (и при отсутствии
// schema_version).
func Parse(body []byte) (*CardUpdated, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, &ParseError{ReasonInvalidJSON, err}
	}
	if fields == nil {
		return nil, &ParseError{ReasonInvalidJSON, errors.New("body is not a JSON object")}
	}

	violation := func(format string, args ...any) (*CardUpdated, error) {
		return nil, &ParseError{ReasonSchemaViolation, fmt.Errorf(format, args...)}
	}

	rawSchema, ok := fields["schema_version"]
	if !ok {
		return violation("schema_version is required")
	}
	schema, ok := asInteger(rawSchema)
	if !ok {
		return violation("schema_version must be an integer")
	}
	if schema != 1 && schema != 2 {
		return nil, &ParseError{ReasonUnknownSchemaVersion, fmt.Errorf("schema_version %d is not supported", schema)}
	}
	ev := &CardUpdated{SchemaVersion: int(schema)}

	if raw, ok := fields["event_id"]; !ok {
		return violation("event_id is required")
	} else if err := json.Unmarshal(raw, &ev.EventID); err != nil || string(raw) == "null" {
		return violation("event_id must be a string")
	}

	raw, ok := fields["article"]
	if !ok {
		return violation("article is required")
	}
	if ev.Article, ok = asInteger(raw); !ok || ev.Article < MinArticle || ev.Article > MaxArticle {
		return violation("article must be an integer from %d to %d", MinArticle, MaxArticle)
	}

	if raw, ok = fields["version"]; !ok {
		return violation("version is required")
	}
	if ev.Version, ok = asInteger(raw); !ok || ev.Version < 1 {
		return violation("version must be an integer not less than 1")
	}

	if raw, ok = fields["occurred_at"]; !ok {
		return violation("occurred_at is required")
	}
	var occurred string
	if err := json.Unmarshal(raw, &occurred); err != nil || string(raw) == "null" {
		return violation("occurred_at must be a string")
	}
	at, err := time.Parse(time.RFC3339Nano, occurred)
	if err != nil {
		return violation("occurred_at must be an RFC 3339 date-time")
	}
	ev.OccurredAt = at

	if raw, ok = fields["deleted"]; ok && schema == 2 {
		if err := json.Unmarshal(raw, &ev.Deleted); err != nil || string(raw) == "null" {
			return violation("deleted must be a boolean")
		}
	}

	if raw, ok = fields["specs"]; ok {
		var specs *[]spec
		if err := json.Unmarshal(raw, &specs); err != nil || specs == nil {
			return violation("specs must be an array of {name, value}")
		}
		if ev.Card.Specs, err = convertSpecs(*specs, "specs"); err != nil {
			return violation("%s", err.Error())
		}
	}
	if raw, ok = fields["spec_groups"]; ok {
		var groups *[]group
		if err := json.Unmarshal(raw, &groups); err != nil || groups == nil {
			return violation("spec_groups must be an array of {title, specs}")
		}
		for i, g := range *groups {
			if g.Title == nil || g.Specs == nil {
				return violation("spec_groups[%d] must have title and specs", i)
			}
			specs, err := convertSpecs(*g.Specs, fmt.Sprintf("spec_groups[%d].specs", i))
			if err != nil {
				return violation("%s", err.Error())
			}
			ev.Card.SpecGroups = append(ev.Card.SpecGroups, normalize.SpecGroup{Title: *g.Title, Specs: specs})
		}
	}
	return ev, nil
}

func convertSpecs(in []spec, path string) ([]normalize.Spec, error) {
	out := make([]normalize.Spec, 0, len(in))
	for i, s := range in {
		if s.Name == nil || *s.Name == "" || s.Value == nil {
			return nil, fmt.Errorf("%s[%d] must have a non-empty name and a string value", path, i)
		}
		out = append(out, normalize.Spec{Name: *s.Name, Value: *s.Value})
	}
	return out, nil
}

// asInteger читает JSON-число как целое: 1.0 подходит, "1" и 1.5 нет.
func asInteger(raw json.RawMessage) (int64, bool) {
	if len(raw) == 0 || raw[0] == '"' {
		return 0, false
	}
	if v, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
		return v, true
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || f != math.Trunc(f) || math.Abs(f) > 1<<53 {
		return 0, false
	}
	return int64(f), true
}

// DeadLetter уходит в топик DLQ. Тело идёт в base64: невалидный JSON
// нельзя вложить в JSON как есть.
type DeadLetter struct {
	Reason           string  `json:"reason"`
	Topic            string  `json:"topic"`
	Partition        int     `json:"partition"`
	Offset           int64   `json:"offset"`
	Payload          string  `json:"payload"`
	FailedAt         string  `json:"failed_at"`
	Key              *string `json:"key,omitempty"`
	Error            string  `json:"error,omitempty"`
	PayloadTruncated bool    `json:"payload_truncated,omitempty"` // payload несёт только начало тела
	PayloadBytes     int     `json:"payload_bytes,omitempty"`     // длина исходного тела, если оно обрезано

	raw []byte // исходное тело для обрезки в Encode
}

// NewDeadLetter собирает конверт для сообщения, которое не удалось разобрать.
func NewDeadLetter(reason, topic string, partition int, offset int64, key, payload []byte, cause error, now time.Time) DeadLetter {
	dl := DeadLetter{
		Reason: reason, Topic: topic, Partition: partition, Offset: offset,
		Payload:  base64.StdEncoding.EncodeToString(payload),
		FailedAt: now.UTC().Format(time.RFC3339),
		raw:      payload,
	}
	if len(key) > 0 {
		k := string(key)
		dl.Key = &k
	}
	if cause != nil {
		dl.Error = cause.Error()
	}
	return dl
}

// Encode возвращает конверт в JSON не длиннее limit байт. Длинное тело
// обрезается с payload_truncated и payload_bytes; если не помещается и пустой
// payload, отбрасываются необязательные error и key.
func (d DeadLetter) Encode(limit int) ([]byte, error) {
	body, err := json.Marshal(d)
	if err != nil || len(body) <= limit {
		return body, err
	}
	d.PayloadTruncated, d.PayloadBytes = true, len(d.raw)
	drops := []func(){func() {}, func() { d.Error = "" }, func() { d.Key = nil }}
	for _, drop := range drops {
		drop()
		d.Payload = ""
		empty, err := json.Marshal(d)
		if err != nil {
			return nil, err
		}
		if room := limit - len(empty); room >= 0 {
			n := min(len(d.raw), base64.StdEncoding.DecodedLen(room))
			d.Payload = base64.StdEncoding.EncodeToString(d.raw[:n])
			return json.Marshal(d)
		}
	}
	return nil, fmt.Errorf("dead letter does not fit into %d bytes", limit)
}
