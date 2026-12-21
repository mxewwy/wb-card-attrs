// Package config читает конфигурацию шлюза из переменных окружения
// (docs/configuration.md). Пустая переменная означает значение по умолчанию.
// Раскладку на диске (SNAPSHOT_DIR, PARTITIONS, SNAPSHOT_KEEP) читает ядро.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"example.com/card-attrs/gateway/internal/domain/catalog"
)

// KafkaOff в KAFKA_BROKERS отключает консьюмер: сервис
// отдаёт загруженный датасет и отвечает degraded.
const KafkaOff = "off"

// Config содержит все настройки сервиса.
type Config struct {
	HTTPAddr string
	CoreAddr string

	KafkaBrokers      []string
	KafkaTopicUpdated string
	KafkaTopicDLQ     string
	KafkaGroup        string

	BootstrapFile    string
	SnapshotInterval time.Duration

	BatchMax          int
	ResolveSpecsFirst []string

	ConsumerMaxAttempts int
	ConsumerRetryBase   time.Duration

	LogLevel string
}

// KafkaEnabled сообщает, нужно ли запускать консьюмер.
func (c Config) KafkaEnabled() bool { return len(c.KafkaBrokers) > 0 }

// Load читает конфигурацию из окружения.
func Load() (Config, error) {
	var err error
	get := func(key, def string) string {
		if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
		return def
	}
	dur := func(key, def string) time.Duration {
		d, e := time.ParseDuration(get(key, def))
		if e != nil && err == nil {
			err = fmt.Errorf("%s: %w", key, e)
		}
		return d
	}
	num := func(key, def string) int {
		n, e := strconv.Atoi(get(key, def))
		if e != nil && err == nil {
			err = fmt.Errorf("%s: %w", key, e)
		}
		return n
	}
	list := func(key, def string) []string {
		var out []string
		for s := range strings.SplitSeq(get(key, def), ",") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
		return out
	}

	c := Config{
		HTTPAddr:            get("HTTP_ADDR", ":8080"),
		CoreAddr:            get("CORE_ADDR", "localhost:9090"),
		KafkaBrokers:        list("KAFKA_BROKERS", "localhost:9092"),
		KafkaTopicUpdated:   get("KAFKA_TOPIC_UPDATED", "card-events"),
		KafkaTopicDLQ:       get("KAFKA_TOPIC_DLQ", "card-events.dlq"),
		KafkaGroup:          get("KAFKA_GROUP", "card-attrs"),
		BootstrapFile:       get("BOOTSTRAP_FILE", "/data/bootstrap.jsonl"),
		SnapshotInterval:    dur("SNAPSHOT_INTERVAL", "60s"),
		BatchMax:            num("BATCH_MAX", "1000"),
		ResolveSpecsFirst:   list("RESOLVE_SPECS_FIRST", "weight_kg"),
		ConsumerMaxAttempts: num("CONSUMER_MAX_ATTEMPTS", "5"),
		ConsumerRetryBase:   dur("CONSUMER_RETRY_BASE", "200ms"),
		LogLevel:            get("LOG_LEVEL", "info"),
	}
	if err != nil {
		return c, err
	}
	if len(c.KafkaBrokers) == 1 && c.KafkaBrokers[0] == KafkaOff {
		c.KafkaBrokers = nil
	}
	switch {
	case c.SnapshotInterval <= 0:
		return c, fmt.Errorf("SNAPSHOT_INTERVAL: must be positive, got %s", c.SnapshotInterval)
	case c.BatchMax < 1:
		return c, fmt.Errorf("BATCH_MAX: must be at least 1, got %d", c.BatchMax)
	case c.ConsumerMaxAttempts < 1:
		return c, fmt.Errorf("CONSUMER_MAX_ATTEMPTS: must be at least 1, got %d", c.ConsumerMaxAttempts)
	case c.ConsumerRetryBase <= 0:
		return c, fmt.Errorf("CONSUMER_RETRY_BASE: must be positive, got %s", c.ConsumerRetryBase)
	}
	for _, k := range c.ResolveSpecsFirst {
		if _, ok := catalog.Index(k); !ok {
			return c, fmt.Errorf("RESOLVE_SPECS_FIRST: unknown key %q", k)
		}
	}
	return c, nil
}
