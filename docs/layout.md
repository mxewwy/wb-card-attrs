# Пакеты шлюза и проверок

Каталоги верхнего уровня кратко перечислены в README, раздел "Что где лежит".

## Слои

Шлюз разложен по слоям `gateway/internal` с зависимостями внутрь: domain <- ports <- app <- adapters. Сценарии в `app` знают только интерфейсы и типы из `ports`, поэтому их тесты идут на двойниках без gRPC, брокера и HTTP-сервера, а правка `core.proto` доходит только до перевода типов в `adapters/out/coregrpc`. Всё собирает точка входа `gateway/cmd/card-attrs`, она же кладёт логгер в корневой контекст. Цена такой раскладки: ответы ядра описаны дважды, в `core.proto` и в `ports`, и новое поле проходит через протокол, порт, перевод и двойник ядра.

Проверки в `checks/` разложены так же: domain и общий прогон сценариев <- ports <- app <- adapters, сборка в `checks/cmd`. Сценарии контракта не вызывают Docker, Kafka и сеть напрямую, поэтому их логика проверяется в `make go-test` без окружения. Шлюз проверки видят только через HTTP, Kafka и gRPC ядра. Ожидания записаны в `internal/dataset` по таблицам контракта, а не взяты из нормализации шлюза: иначе ошибка шлюза стала бы эталоном. Шлюз импортирует датасет только в тестах.

Направление импортов в обоих деревьях проверяет depguard в `make lint` (`.golangci.yml`): внутренние слои не импортируют адаптеры, транспорт и `net/http`, адаптеры не импортируют друг друга, проверки не импортируют шлюз, двойник ядра `internal/coretest` не импортирует ни шлюз, ни проверки. Большинство правил файлы `_test.go` не проверяют: тесты сценариев собирают сценарии с настоящими адаптерами. Правила для `checks/`, `internal/dataset` и `internal/coretest` действуют и на тесты.

## Пакеты

| Путь | Слой | Что внутри |
|---|---|---|
| `proto/core/v1` | контракт | `core.proto` и сгенерированный Go-код: `Init`, `LoadSnapshot`, `Bootstrap`, `Lookup`, `State`, `Apply`, `WriteSnapshot`, `Stats`; правила для любого ядра в шапке файла |
| `gateway/cmd/card-attrs` | шлюз, точка сборки | конфигурация из окружения; адаптеры подключаются к сценариям в `service.go`; остановка по SIGTERM не дольше 10 секунд; тесты собранного шлюза |
| `gateway/cmd/healthcheck` | шлюз, запуск | пробник для distroless-образа: код выхода 0, если URL отвечает кодом меньше 400 |
| `gateway/Dockerfile` | шлюз, запуск | `card-attrs` и `healthcheck` в distroless-образе; контекст сборки это корень репозитория |
| `gateway/internal/config` | шлюз, точка сборки | переменные окружения со значениями по умолчанию (`docs/configuration.md`) |
| `gateway/internal/domain/catalog` | шлюз, домен | четыре ключа с типом, кодировкой и именем характеристики; хэш схемы для сверки с ядром |
| `gateway/internal/domain/normalize` | шлюз, домен | конвейер нормализации: EXTRACT, RESOLVE, NORMALIZE, TYPE, STATUS; грамматика числа с единицей; правило конфликта |
| `gateway/internal/domain/event` | шлюз, домен | разбор `CardUpdated` версий 1 и 2, причины отказа в порядке контракта, конверт `DeadLetter` |
| `gateway/internal/domain/apply` | шлюз, домен | строка датасета из события, исходы `applied`, `duplicate`, `stale`, `error` |
| `gateway/internal/ports` | шлюз, порты | интерфейсы `Core` с узкими `CoreReader` и `CoreApplier`, `EventSource`, `DeadLetter`, `Metrics`; типы ответов ядра и ошибки; виды записей лога; логгер в контексте (`WithLogger`, `Logger`) |
| `gateway/internal/app/lifecycle` | шлюз, сценарии | `Init`, загрузка ядра из снапшота или бутстрапа, догон дельт, готовность, расписание снапшотов, перезагрузка ядра без состояния, остановка |
| `gateway/internal/app/bootstrap` | шлюз, сценарии | первичная загрузка: файл JSONL через тот же разбор и нормализацию, что и события, потоком в ядро |
| `gateway/internal/app/consumer` | шлюз, сценарии | чтение с offset из манифеста, микробатч одним `Apply`, DLQ, повторы для брокера и недоступного ядра, отставание |
| `gateway/internal/app/query` | шлюз, сценарии | батч и состояние артикула через `ports.CoreReader`, `core_unavailable` и сигнал о потере состояния ядра |
| `gateway/internal/app/health` | шлюз, сценарии | готовность: `loading`, `ok`, `degraded`, `down`; обработчик не ходит ни в брокер, ни в ядро |
| `gateway/internal/adapters/in/httpapi` | шлюз, входящий адаптер | разбор и проверка запроса, батч из колонок ядра в JSON, формат ошибок, `X-Request-Id`, метрики по шаблону пути |
| `gateway/internal/adapters/in/kafka` | шлюз, входящий адаптер | `ports.EventSource`: чтение партиции с offset без consumer group; коммит offset группы |
| `gateway/internal/adapters/out/kafka` | шлюз, исходящий адаптер | `ports.DeadLetter`: публикация конверта в DLQ с подтверждением |
| `gateway/internal/adapters/out/coregrpc` | шлюз, исходящий адаптер | `ports.Core` по gRPC: перевод типов (`convert.go`), переподключение, доступность ядра для `/health`, `ports.ErrNotInitialized` |
| `gateway/internal/adapters/out/metrics` | шлюз, исходящий адаптер | `ports.Metrics`: набор контракта, раздел 4, с нулевыми сериями; метрики датасета из `Stats` на каждый scrape |
| `gateway/internal/adapters/out/logx` | шлюз, исходящий адаптер | лог в JSON через `log/slog`, поля `ts`, `level`, `msg`, `event` |
| `gateway/internal/coretest` | шлюз, тесты | двойник ядра из `internal/coretest` с клиентом `coregrpc`, рестартом и остановкой; брокер в памяти и буфер лога для тестов шлюза |
| `internal/coretest` | общий, двойник ядра | сервер `core.proto` на картах Go через bufconn (gRPC через буфер в памяти, без сети), с рестартом без состояния и снапшотом по контракту, раздел 7; его поднимают тесты шлюза и `TestDoubleFollowsProtocol` в `checks/internal/app/protocol`; знает только протокол и gRPC |
| `internal/dataset` | общий, данные проверки | файл бутстрапа на 1000 карточек и тела событий по контракту, раздел 1.1; каталог с `schema_hash` по правилу `core.proto`; ожидаемые ячейки и строки для ядра; шлюз импортирует его только в тестах |
| `checks/cmd/check` | проверки, точка сборки | флаги и сборка адаптеров для 27 сценариев контракта, раздел 6; генератор файла бутстрапа `-bootstrap` |
| `checks/cmd/corecheck` | проверки, точка сборки | проверка ядра по протоколу: флаги, клиент gRPC, рестарт через `compose`, каталог снапшотов через `compose` или `localfs` |
| `checks/internal/domain` | проверки, домен | серии и приросты метрик (раздел 4), манифест и версии снапшота (раздел 7), ожидаемое состояние датасета ядра и решение по версии |
| `checks/internal/scenario` | проверки, прогон | выбор по `-only` и `-stage`, таймаут, пропуск, опрос до таймаута, строки PASS, FAIL, SKIP и итог |
| `checks/internal/ports` | проверки, порты | `Service` (HTTP API и метрики), `Broker`, `Containers` (контейнеры и лог сервиса), `Snapshots`, `Faults`, `Load`; ячейки и ответы API |
| `checks/internal/app/contract` | проверки, сценарии | 27 сценариев раздела 6, файл на сценарий; готовность и чистота окружения перед прогоном |
| `checks/internal/app/protocol` | проверки, сценарии | 14 сценариев gRPC без шлюза и Kafka по этапам 2 и 3, файл на сценарий; `Run` для команды `corecheck` и `TestDoubleFollowsProtocol` на двойнике ядра |
| `checks/internal/adapters` | проверки, адаптеры | `httpsvc` (HTTP API, метрики и Toxiproxy), `kafka`, `compose` (контейнеры, лог, `snaptool`, общий для обеих команд), `localfs`, `k6` |

## Один Go-модуль

Шлюз и проверки это один Go-модуль `example.com/card-attrs` с одним `go.mod` в корне, без `replace`; `make test` и `make lint` покрывают оба.

Каталог ключей, тела событий и ожидаемые ячейки проверки берут из `internal/dataset`, где они записаны по таблицам контракта. Что нормализация и каталог шлюза дают те же строки и тот же `schema_hash`, проверяют тесты шлюза `TestNormalizeMatchesDataset`, `TestEventsMatchDataset` и `TestCatalogMatchesDataset`. Бинарники `gateway/cmd` от `checks/`, `internal/dataset` и `internal/coretest` не зависят.
