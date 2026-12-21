package config

import (
	"strings"
	"testing"
	"time"
)

var allVars = []string{
	"HTTP_ADDR", "CORE_ADDR", "KAFKA_BROKERS", "KAFKA_TOPIC_UPDATED", "KAFKA_TOPIC_DLQ", "KAFKA_GROUP", "BOOTSTRAP_FILE",
	"SNAPSHOT_INTERVAL", "BATCH_MAX", "RESOLVE_SPECS_FIRST",
	"CONSUMER_MAX_ATTEMPTS", "CONSUMER_RETRY_BASE", "LOG_LEVEL",
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range allVars {
		t.Setenv(k, "")
	}
}

func TestLoadDefaultsMatchContract(t *testing.T) {
	clearEnv(t)
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != ":8080" || c.KafkaTopicUpdated != "card-events" || c.KafkaTopicDLQ != "card-events.dlq" || c.KafkaGroup != "card-attrs" {
		t.Errorf("адреса и топики: %+v", c)
	}
	if len(c.KafkaBrokers) != 1 || c.KafkaBrokers[0] != "localhost:9092" || !c.KafkaEnabled() {
		t.Errorf("брокеры: %v", c.KafkaBrokers)
	}
	if c.BootstrapFile != "/data/bootstrap.jsonl" || c.CoreAddr != "localhost:9090" {
		t.Errorf("файл бутстрапа и адрес ядра: %q %q", c.BootstrapFile, c.CoreAddr)
	}
	if c.SnapshotInterval != 60*time.Second || c.BatchMax != 1000 {
		t.Errorf("снапшот и батч: %+v", c)
	}
	if len(c.ResolveSpecsFirst) != 1 || c.ResolveSpecsFirst[0] != "weight_kg" {
		t.Errorf("правило конфликта: %v", c.ResolveSpecsFirst)
	}
	if c.ConsumerMaxAttempts != 5 || c.ConsumerRetryBase != 200*time.Millisecond || c.LogLevel != "info" {
		t.Errorf("консьюмер и лог: %+v", c)
	}
}

func TestLoadVariantAndKafkaOff(t *testing.T) {
	clearEnv(t)
	t.Setenv("BATCH_MAX", "500")
	t.Setenv("CORE_ADDR", "core:9090")
	t.Setenv("SNAPSHOT_INTERVAL", "5s")
	t.Setenv("RESOLVE_SPECS_FIRST", "items_in_pack, weight_kg")
	t.Setenv("KAFKA_BROKERS", "off")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.BatchMax != 500 || c.CoreAddr != "core:9090" || c.SnapshotInterval != 5*time.Second {
		t.Errorf("вариант не прочитан: %+v", c)
	}
	if len(c.ResolveSpecsFirst) != 2 || c.ResolveSpecsFirst[0] != "items_in_pack" {
		t.Errorf("список ключей: %v", c.ResolveSpecsFirst)
	}
	if c.KafkaEnabled() {
		t.Error("KAFKA_BROKERS=off должен отключать консьюмер")
	}
}

func TestLoadRejectsInvalid(t *testing.T) {
	cases := map[string]string{
		"SNAPSHOT_INTERVAL":     "abc",
		"BATCH_MAX":             "-1",
		"RESOLVE_SPECS_FIRST":   "color",
		"CONSUMER_MAX_ATTEMPTS": "x",
		"CONSUMER_RETRY_BASE":   "0s",
	}
	for key, val := range cases {
		t.Run(key, func(t *testing.T) {
			clearEnv(t)
			t.Setenv(key, val)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), key) {
				t.Errorf("%s=%q: ошибка %v", key, val, err)
			}
		})
	}
}
