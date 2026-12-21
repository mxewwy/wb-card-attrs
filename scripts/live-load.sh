#!/usr/bin/env bash
# Фоновая нагрузка, чтобы панели дашборда жили при разборе сбоев (тема 2.5). До Ctrl-C идут
# батчи из 100 артикулов (около 3.5 в секунду), батч с отсутствующим артикулом раз в секунду
# и событие CardUpdated раз в секунду; каждое десятое событие битое и уходит в DLQ.
# Запуск на поднятом окружении: scripts/live-load.sh, VARIANT=N как у make up. Оверлей
# observability пишет практикант (README, раздел "Что оставлено практиканту").
# После нагрузки окружение не чистое: перед make check-running нужен make down && make up.
set -uo pipefail
cd "$(dirname "$0")/.."
APP="${APP:-http://localhost:8080}"
VARIANT="${VARIANT:-1}"
COMPOSE=(docker compose --env-file "deploy/variants/${VARIANT}.env" -f deploy/docker-compose.yml)

list=""
for ((a = 30000101; a <= 30000200; a++)); do list="$list$a,"; done # не seq: BSD seq печатает большие числа как 3e+07
BIG="{\"articles\":[${list%,}]}"

hits() {
  while true; do
    curl -s -o /dev/null -H 'Content-Type: application/json' "$APP/v1/attrs/batch" -d "$BIG"
    sleep 0.2
  done
}

misses() {
  while true; do
    curl -s -o /dev/null -H 'Content-Type: application/json' "$APP/v1/attrs/batch" -d '{"articles":[30000101,39000001,30000102,30000004,30000003]}'
    sleep 1
  done
}

# uuidgen есть не везде, в Linux UUID даёт ядро ОС.
uuid() {
  if command -v uuidgen >/dev/null; then uuidgen | tr 'A-Z' 'a-z'; else cat /proc/sys/kernel/random/uuid; fi
}

events() {
  local v="$(date +%s)" n=0 a w # версия от времени: повторный запуск продолжает рост версий
  while true; do
    n=$((n + 1)); v=$((v + 1))
    a=$((30000701 + n % 10))
    w=$((1 + n % 20))
    if [ $((n % 10)) -eq 0 ]; then
      printf '%d:{"event_id": "x"\n' "$a"
    else
      printf '%d:{"event_id":"%s","schema_version":1,"article":%d,"version":%d,"occurred_at":"%s","specs":[{"name":"Штук в упаковке","value":"%d шт"}],"spec_groups":[{"title":"Основное","specs":[{"name":"Страна-изготовитель","value":"Россия"}]},{"title":"Размеры и масса","specs":[{"name":"Масса с упаковкой","value":"%d.5 кг"}]}]}\n' \
        "$a" "$(uuid)" "$a" "$v" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$((1 + n % 6))" "$w"
    fi
    sleep 1
  done | "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
      --topic card-events --property parse.key=true --property key.separator=: >/dev/null 2>&1
}

hits & misses & events &
trap 'kill 0' INT TERM EXIT
echo "live load: батчи из 100 артикулов около 3.5 в секунду, батч с not_found раз в секунду (вместе около 4.5 запроса в секунду), событие раз в секунду, каждое десятое в DLQ; Ctrl-C для остановки"
wait
