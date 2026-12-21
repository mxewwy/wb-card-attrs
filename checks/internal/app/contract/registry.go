package contract

import (
	"context"
	"time"

	"example.com/card-attrs/checks/internal/scenario"
)

// spec повторяет строку таблицы сценариев (контракт, раздел 6). Stage это 2, 3
// или scenario.StageChaos: сценарии 26 и 27 не входят в прогон -stage 3; Setup
// включает сценарий этапа 2 в прогон этапа 3 с полными проверками.
type spec struct {
	scenario.Scenario
	run func(ctx context.Context, e *Env) error
}

type sc = scenario.Scenario

var table = []spec{
	{sc{Num: 1, Name: "health", Stage: 2, Setup: true}, s01Health},
	{sc{Num: 2, Name: "keys_catalog", Stage: 2}, s02KeysCatalog},
	{sc{Num: 3, Name: "batch_validation", Stage: 2}, s03BatchValidation},
	{sc{Num: 4, Name: "batch_ok", Stage: 2}, s04BatchOK},
	{sc{Num: 5, Name: "not_found", Stage: 2}, s05NotFound},
	{sc{Num: 6, Name: "cell_status", Stage: 2}, s06CellStatus},
	{sc{Num: 7, Name: "normalize_units", Stage: 2}, s07NormalizeUnits},
	{sc{Num: 8, Name: "resolve_conflict", Stage: 2}, s08ResolveConflict},
	{sc{Num: 9, Name: "encodings", Stage: 2}, s09Encodings},
	{sc{Num: 10, Name: "keys_subset", Stage: 2}, s10KeysSubset},
	{sc{Num: 11, Name: "metrics_present", Stage: 2, Setup: true}, s11MetricsPresent},
	{sc{Num: 12, Name: "request_id", Stage: 2}, s12RequestID},
	{sc{Num: 13, Name: "event_applied", Stage: 3}, s13EventApplied},
	{sc{Num: 14, Name: "duplicate_ignored", Stage: 3}, s14DuplicateIgnored},
	{sc{Num: 15, Name: "stale_ignored", Stage: 3}, s15StaleIgnored},
	{sc{Num: 16, Name: "poison_to_dlq", Stage: 3}, s16PoisonToDLQ},
	{sc{Num: 17, Name: "schema_versions", Stage: 3}, s17SchemaVersions},
	{sc{Num: 18, Name: "restart_from_snapshot", Stage: 3, Compose: true, Timeout: 120 * time.Second}, s18RestartFromSnapshot},
	{sc{Num: 19, Name: "response_size", Stage: 2, Optional: true}, s19ResponseSize},
	{sc{Num: 20, Name: "footprint", Stage: 2, Optional: true}, s20Footprint},
	{sc{Num: 21, Name: "latency", Stage: 2, Optional: true}, s21Latency},
	{sc{Num: 22, Name: "consistent_read", Stage: 3, Optional: true, Timeout: 90 * time.Second}, s22ConsistentRead},
	{sc{Num: 23, Name: "snapshot_corrupted", Stage: 3, Optional: true, Compose: true, Timeout: 120 * time.Second}, s23SnapshotCorrupted},
	{sc{Num: 24, Name: "replay_history", Stage: 3, Optional: true, Timeout: 90 * time.Second}, s24ReplayHistory},
	{sc{Num: 25, Name: "broker_down", Stage: 3, Optional: true, Compose: true, Timeout: 150 * time.Second}, s25BrokerDown},
	{sc{Num: 26, Name: "broker_latency", Stage: scenario.StageChaos, Chaos: true, Timeout: 120 * time.Second}, s26BrokerLatency},
	{sc{Num: 27, Name: "broker_outage", Stage: scenario.StageChaos, Chaos: true, Timeout: 150 * time.Second}, s27BrokerOutage},
}

// Scenarios возвращает сценарии контракта по порядку номеров, привязанные к e.
func Scenarios(e *Env) []scenario.Scenario {
	out := make([]scenario.Scenario, len(table))
	for i, s := range table {
		out[i] = s.Scenario
		out[i].Run = func(ctx context.Context) error { return s.run(ctx, e) }
	}
	return out
}
