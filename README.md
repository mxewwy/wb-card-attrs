# card-attrs

Сервис выдаёт значения атрибутов карточек батчами, хранит их в памяти и обновляет из Kafka. При перезапуске загружает снапшот и догоняет историю сообщений.

## Назначение и границы

Вариант 2: BATCH_MAX=500, PARTITIONS=8, SNAPSHOT_KEEP=2, приоритет specs для items_in_pack. Шлюз на Go предоставлен в стартовом репозитории, ядро написано на C++20. Поиск по значениям, выдача карточки целиком и репликация в рамки учебного сервиса не входят. Датасет проверки — 1000 карточек.

| Параметр | Значение |
|---|---|
| шлюз | HTTP :8080, gRPC-клиент, нормализация, Kafka, метрики, лог |
| ядро | gRPC :9090, база и overlay, снапшоты |
| брокер | Kafka, card-events (3 партиции), card-events.dlq (1) |
| персистентность | локальный том snapshots, bootstrap.jsonl при отсутствии пригодной версии |

Проектная документация: [wb-space](https://github.com/mxewwy/wb-space); [ADR ядра](docs/adr/0003-core-cpp-columnar.md), [вариант](docs/adr/0004-variant-2.md), [пороги алертов](docs/adr/0005-observability-alerts.md).

## Запуск

Go 1.27+, Docker Compose v2 и Make. Из корня репозитория:

```sh
make up VARIANT=2
curl -s http://localhost:8080/health
```

Ожидается HTTP 200 и status=ok не позже 60 с после up. Время своего первого запуска и рестарта уточняется по логам. Шлюз доступен на localhost:8080, Kafka на localhost:9092, ядро только внутри compose. Для публичного стенда наружу выводится HTTP шлюза через отдельный reverse proxy; Kafka и gRPC не публикуются.

```sh
make up-observability VARIANT=2
```

Prometheus: http://localhost:9090; Grafana: http://localhost:3000 (локальный пользователь по умолчанию, сменить пароль при первом входе). Дашборд card-attrs provisioned автоматически. Порт Prometheus не объединять с оверлеем corecheck, который публикует 9090 для ядра.

```sh
make logs VARIANT=2
make down VARIANT=2
```

make down удаляет снапшоты и данные Kafka, поэтому только для чистого учебного окружения. Не выполнять на стенде с данными, которые требуется сохранять.

## Переменные окружения

Полный список шлюза и ядра с дефолтами: [docs/configuration.md](docs/configuration.md). В compose SNAPSHOT_INTERVAL=5s вместо 60s для ограниченного времени проверки; параметры варианта подставляются из deploy/variants/2.env.

## Контракт

[OpenAPI](api/openapi.yaml), [схема событий](api/events.schema.json), [core.proto](proto/core/v1/core.proto), [контракт проверки](docs/verification-contract.md).

| Метод и путь | Назначение |
|---|---|
| GET /health | готовность и состояние Kafka |
| GET /v1/keys | каталог ключей |
| POST /v1/attrs/batch | атрибуты по списку артикулов; dict, num, sparse |
| GET /v1/articles/{article}/state | состояние и версия артикула |
| GET /metrics | метрики Prometheus |

Ответы 400 на невалидные запросы, 404 для отсутствующего артикула в state, 503 not_ready при недоступном ядре. При потере брокера после готовности чтение из памяти продолжается в degraded. Сообщения применяются по версии: applied, duplicate, stale; неразобранные сообщения отправляются в DLQ. Удалённый артикул сохраняет версию.

## Устройство

| Компонент | Ответственность | Проверка |
|---|---|---|
| gateway/internal/domain | разбор и нормализация | make go-test |
| gateway/internal/app | консьюмер, жизненный цикл, батч | make go-test |
| gateway/internal/adapters | HTTP, Kafka, gRPC, метрики | make go-test, make check-stage2 |
| core/store.hpp | колонки и поиск | make core-test |
| core/service.cpp | RPC, публикация View и Apply | make corecheck |
| core/snapshot.cpp | запись и восстановление | make core-test, make check-stage3 |

Изменение шлюза относительно стартера — гистограмма задержки успешного Apply. [Подробнее о ядре](core/README.md).

## Метрики и логи

Обязательные метрики с labels описаны в [контракте, §4](docs/verification-contract.md). Память и строки базы, overlay, view_swaps_total шлюз читает из Stats. При недоступном ядре эти метрики могут замереть. Дополнительная event_freshness_seconds измеряет задержку от occurred_at до подтверждённого Apply, разрешение 1 с, без label article; отрицательная разность ограничена нулём. Пустое окно не означает свежесть.

[Дашборд](deploy/grafana/dashboards/card-attrs.json), [правила алертов](deploy/prometheus/alerts.yml). Prometheus опрашивает app каждые 5 с. Логи app и core в JSON: request_id для батча, topic/partition/offset для события, snapshot_loaded с result для восстановления. Инциденты: [docs/incidents.md](docs/incidents.md).

## Известные ограничения

Один экземпляр, без репликации; дополнительный переход gRPC. Обновление overlay копирует его, а запись снапшота сериализует писателей. Готовность при первом старте требует Kafka. После рестарта возможен повтор конверта DLQ. Смена варианта требует чистого окружения. При смене схемы сохраняется одна предыдущая версия дополнительно; после окна отката её удаляет оператор, проверив Kafka offsets. [ADR-0003](docs/adr/0003-core-cpp-columnar.md).

## Как проверить

```sh
make go-test
make core-test
make corecheck VARIANT=2
make check-stage2 VARIANT=2
make check-stage3 VARIANT=2
make down VARIANT=2
make up-observability VARIANT=2
# на чистом окружении
make check-running VARIANT=2 CHECK_ARGS="-optional -compose"
```

Цели check* и corecheck* пересоздают томы; make check-running требует чистого окружения. Для этапа 3 сохранены 14/14 сценариев протокола, HTTP-проверки и разбор двух инцидентов. [Оценка 2.5](docs/estimate-2.5.md), [чек-лист совместимости](docs/compatibility-checklist.md), [сбор логов и отчётов](scripts/stage3-evidence.sh).

Этап 4: `make ci VARIANT=2 CORE=core`, `make corecheck VARIANT=2`, `make check-chaos VARIANT=2`. [Результаты и DoD](docs/stage4/dod.md), [CI на `e87ccbd`](https://github.com/mxewwy/wb-card-attrs/actions/runs/51088672206). Прогоны выполняются на отдельном Compose-проекте: проверочные цели удаляют его данные.
