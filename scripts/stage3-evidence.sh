#!/usr/bin/env bash
# Run only on a disposable local environment: make check* deletes snapshots and Kafka data.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ${1:-} != --clean-test ]]; then
  echo 'Usage: bash scripts/stage3-evidence.sh --clean-test (destroys local test data)' >&2
  exit 2
fi
command -v docker >/dev/null; command -v go >/dev/null
command -v setsid >/dev/null
export VARIANT=2
out="${STAGE3_EVIDENCE_DIR:-/tmp/card-attrs-stage3-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$out"; out="$(cd "$out" && pwd)"
compose=(docker compose --env-file deploy/variants/2.env -f deploy/docker-compose.yml -f deploy/docker-compose.observability.yml)
run() {
  local name=$1; shift
  set +e
  "$@" 2>&1 | tee "$out/$name.log"
  local rc=${PIPESTATUS[0]}
  set -e
  printf '%s %s\n' "$name" "$rc" >> "$out/status.txt"
}
run core-test make core-test VARIANT=2
run go-test make go-test
run corecheck make corecheck VARIANT=2
run check-stage2 make check-stage2 VARIANT=2
run check-stage3 make check-stage3 VARIANT=2 WITH=observability
"${compose[@]}" logs --no-color app > "$out/stage3-app.log"
"${compose[@]}" logs --no-color core > "$out/stage3-core.log"
# Clean run for dashboard population as required; not mixed with background load.
make down VARIANT=2
make up-observability VARIANT=2
run prom-config "${compose[@]}" exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
run alerts "${compose[@]}" exec -T prometheus promtool check rules /etc/prometheus/alerts.yml
run check-running make check-running VARIANT=2 CHECK_ARGS="-optional -compose"
"${compose[@]}" logs --no-color app > "$out/check-running-app.log"
curl -fsS http://localhost:9090/api/v1/rules > "$out/alerts.json" || true
# Reset before the manual incident.
make down VARIANT=2
make up-observability VARIANT=2
load=''
trap 'if [[ -n $load ]]; then kill -TERM -- -"$load" 2>/dev/null || true; fi' EXIT
ready=0
for _ in $(seq 1 90); do
  if curl -fsS http://localhost:8080/health | grep -q '"status":"ok"'; then ready=1; break; fi
  sleep 1
done
[[ $ready == 1 ]] || { echo "service not ready" >&2; exit 1; }
setsid bash scripts/live-load.sh > "$out/live-load.log" 2>&1 & load=$!
sleep 10
date -u +%FT%TZ > "$out/core-stop-time.txt"
"${compose[@]}" stop core
sleep 20
curl -sS http://localhost:8080/health > "$out/health-during.json"
date -u +%FT%TZ > "$out/core-start-time.txt"
"${compose[@]}" start core
for _ in $(seq 1 90); do
  if curl -fsS http://localhost:8080/health | grep -q '"status":"ok"'; then
    date -u +%FT%TZ > "$out/core-ready-time.txt"
    break
  fi
  sleep 1
done
sleep 5
kill -TERM -- -"$load" 2>/dev/null || true; load=''
"${compose[@]}" logs --no-color app > "$out/core-stop-app.log"
"${compose[@]}" logs --no-color core > "$out/core-stop-core.log"
curl -fsS http://localhost:8080/metrics > "$out/metrics.txt"
echo "Evidence saved: $out"
