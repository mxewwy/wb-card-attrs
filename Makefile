# Цели стартового репозитория card-attrs. Список: make help. Совместим с GNU Make 3.81 (macOS).
.DEFAULT_GOAL := help

# Вариант кейса: deploy/variants/N.env для сервиса, api/variants.json для проверок.
VARIANT ?= 1

# Каталог ядра с Dockerfile; уходит в compose (build.dockerfile).
CORE ?= core
export CORE

# Дополнения compose через пробел, файлы deploy/docker-compose.<имя>.yml: chaos, observability, свой local.
WITH ?=
OVERLAYS = $(WITH)


GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
ENV_FILE = deploy/variants/$(VARIANT).env
COMPOSE_FILES = deploy/docker-compose.yml $(foreach o,$(OVERLAYS),deploy/docker-compose.$(o).yml)
COMPOSE = docker compose --env-file $(ENV_FILE) $(foreach f,$(COMPOSE_FILES),-f $(f))
CHECK = go run ./checks/cmd/check -variant $(VARIANT)

envvar = $(shell sed -n 's/^$(1)=//p' $(ENV_FILE))
empty :=
space := $(empty) $(empty)
comma := ,

.PHONY: help need-core need-variant need-overlays ci lint test go-test core-test bench image proto bootstrap validate-api \
	up up-chaos up-observability down logs load \
	check check-optional check-stage2 check-stage3 check-chaos check-running \
	corecheck corecheck-stage2 corecheck-stage3

help: ## этот список
	@grep -hE '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-18s %s\n", $$1, $$2}'
	@echo "Переменные: VARIANT=N вариант кейса, CORE=каталог ядра, WITH=\"chaos observability\" дополнения compose."
	@echo "Цели check-*, кроме check-running, и corecheck* сами пересоздают окружение; make up перед ними не нужен."

# Ядро пишет практикант: пока в каталоге CORE нет Dockerfile, цели окружения останавливаются с подсказкой.
need-core:
	@test -f $(CORE)/Dockerfile || { echo "нет $(CORE)/Dockerfile: требования в README, раздел 'Ядро практиканта'"; exit 1; }

need-variant:
	@test -f $(ENV_FILE) || { echo "нет $(ENV_FILE): VARIANT это номер варианта кейса, файлы в deploy/variants"; exit 1; }

# Дополнения compose из WITH и целей up-*: каждому нужен свой файл. Оверлей observability пишет практикант.
need-overlays:
	@for o in $(OVERLAYS); do \
	  test -f deploy/docker-compose.$$o.yml && continue; \
	  if [ "$$o" = observability ]; then \
	    echo "нет deploy/docker-compose.observability.yml: оверлей с Prometheus и Grafana пишет практикант (тема 2.5, задание этапа 3), требования в README, раздел 'Что оставлено практиканту'"; \
	  else \
	    echo "нет deploy/docker-compose.$$o.yml: WITH перечисляет дополнения compose по именам файлов deploy/docker-compose.<имя>.yml"; \
	  fi; \
	  exit 1; \
	done

# Весь конвейер одной целью, её же вызывает CI любой платформы. Пока ядра нет,
# остаются проверка API, линтер и юнит-тесты.
ci: validate-api lint go-test ## конвейер: API, линтер, юнит-тесты; с Dockerfile ядра ещё core-test, image, corecheck, check
	@if [ -f $(CORE)/Dockerfile ]; then \
	  $(MAKE) core-test image corecheck check || { $(MAKE) logs FOLLOW=; $(MAKE) down; exit 1; }; \
	  $(MAKE) down; \
	else echo "нет $(CORE)/Dockerfile: core-test, image, corecheck и check пропущены"; fi

lint: ## go mod verify и golangci-lint, включая правила направления импортов шлюза и проверок
	go mod verify
	$(GOLANGCI_LINT) run ./...

test: go-test $(if $(wildcard $(CORE)/Dockerfile),core-test) ## go-test и, если есть Dockerfile ядра, core-test

go-test: ## юнит-тесты Go-модуля с -race и покрытием, ядро не нужно
	go test -race -count=1 -coverprofile=coverage.out ./...
	@go tool cover -func=coverage.out | tail -1

core-test: need-core ## линт и тесты ядра: стадия test его Dockerfile
	docker build --target test --output type=cacheonly -f $(CORE)/Dockerfile .

BENCH_COUNT ?= 1
bench: ## бенчмарк шлюза; BENCH_COUNT=5 повторяет 5 раз
	go test -run '^$$' -bench . -benchmem -count $(BENCH_COUNT) ./gateway/internal/domain/apply/

image: need-core ## образы шлюза и ядра CORE
	docker build -f gateway/Dockerfile -t card-attrs:local .
	docker build -f $(CORE)/Dockerfile -t card-attrs-core:local .

PROTOC_GEN_GO = v1.36.11
PROTOC_GEN_GO_GRPC = v1.5.1
proto: ## Go-код из proto/core/v1/core.proto в Docker, protoc локально не нужен
	docker run --rm -v "$(CURDIR)":/src -w /src golang:1.27-alpine sh -ec '\
	  apk add --no-cache protobuf protobuf-dev >/dev/null; \
	  go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO); \
	  go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC); \
	  protoc -I proto --go_out=proto --go_opt=paths=source_relative \
	    --go-grpc_out=proto --go-grpc_opt=paths=source_relative core/v1/core.proto; \
	  chown $(shell id -u):$(shell id -g) proto/core/v1/*.go'

bootstrap: ## файл бутстрапа deploy/data/bootstrap.jsonl на 1000 карточек
	go run ./checks/cmd/check -bootstrap deploy/data/bootstrap.jsonl

# Пакеты ставятся в .venv репозитория. Нужен Python 3.10 или новее, другой интерпретатор задаёт PYTHON.
PYTHON ?= python3
PY_DEPS = openapi-spec-validator==0.9.0 jsonschema==4.26.0 pyyaml==6.0.3
.venv/deps.ok:
	@$(PYTHON) -c 'import sys; sys.exit(sys.version_info < (3, 10))' || { echo "нужен Python 3.10 или новее: make validate-api PYTHON=python3.12"; exit 1; }
	$(PYTHON) -m venv --clear .venv
	.venv/bin/python -m pip install -q --disable-pip-version-check $(PY_DEPS)
	@touch $@

validate-api: .venv/deps.ok ## api/openapi.yaml, примеры api/events.schema.json, согласие deploy/variants с api/variants.json
	.venv/bin/python scripts/validate_api.py

# --- Окружение
up: need-variant need-overlays need-core bootstrap ## окружение: kafka, топики, ядро, шлюз; WITH добавляет дополнения
	$(COMPOSE) up -d --build

up-chaos: OVERLAYS += $(if $(filter chaos,$(WITH)),,chaos)
up-chaos: up ## окружение с Toxiproxy между app и kafka

up-observability: OVERLAYS += $(if $(filter observability,$(WITH)),,observability)
up-observability: up ## окружение плюс оверлей observability, его пишет практикант

down: ## снять окружение с дополнениями, удалить том снапшотов и данные брокера
	$(COMPOSE) --profile tools down -v --remove-orphans

FOLLOW ?= -f
logs: ## лог шлюза и ядра; FOLLOW= печатает лог без слежения
	$(COMPOSE) logs $(FOLLOW) app core

load: ## нагрузка k6 по scripts/load.js: 200 RPS 30 секунд, порог p95 20 мс
	@command -v k6 >/dev/null || { echo "k6 не найден в PATH: brew install k6 или https://github.com/grafana/k6/releases"; exit 1; }
	k6 run scripts/load.js

# --- Контракт: down с томом снапшотов, up, прогон checks/cmd/check.
# Без down ядро осталось бы с прежним томом, и сценарии 1 и 7 упали бы на чужом снапшоте.
# Готовности ждёт сама проверка в сценарии 1.
check:          need-variant need-overlays need-core bootstrap ## обязательные сценарии 1-18
check-optional: need-variant need-overlays need-core bootstrap ## сценарии 1-25
check-stage2:   need-variant need-overlays need-core bootstrap ## этап 2: сценарии 1-12 и 19-21
check-stage3:   need-variant need-overlays need-core bootstrap ## этап 3: сценарии 1, 11, 13-18 и 22-25
check-chaos:    need-variant need-overlays need-core bootstrap ## все 27 сценариев, 26 и 27 через Toxiproxy
check:          SET = -compose
check-optional: SET = -optional -compose
check-stage2:   SET = -stage 2 -optional
check-stage3:   SET = -stage 3 -optional -compose
check-chaos:    SET = -optional -compose -chaos
check-chaos:    OVERLAYS += $(if $(filter chaos,$(WITH)),,chaos)
check check-optional check-stage2 check-stage3 check-chaos:
	$(COMPOSE) --profile tools down -v --remove-orphans
	$(COMPOSE) up -d --build
	$(CHECK) $(SET)

CHECK_ARGS ?= -compose
check-running: ## прогон на поднятом чистом окружении без пересоздания; набор задаёт CHECK_ARGS
	$(CHECK) $(CHECK_ARGS)

# --- Протокол ядра: только контейнер core с чистым томом (оверлей corecheck).
# PARTITIONS и SNAPSHOT_KEEP берутся из варианта кейса.
CORECHECK_ARGS ?=
corecheck:        need-variant need-core ## ядро по протоколу gRPC без шлюза и Kafka, 14 сценариев; CORECHECK_ARGS как есть
corecheck-stage2: need-variant need-core ## протокол этапа 2: 1-8, 11, 12
corecheck-stage3: need-variant need-core ## протокол этапа 3: 9, 10, 13, 14, подготовка 1-4, 11
corecheck-stage2: STAGE = -stage 2
corecheck-stage3: STAGE = -stage 3
corecheck corecheck-stage2 corecheck-stage3: OVERLAYS = corecheck $(filter-out corecheck,$(WITH))
corecheck corecheck-stage2 corecheck-stage3: need-overlays
	$(COMPOSE) --profile tools down -v --remove-orphans
	$(COMPOSE) up -d --build core
	go run ./checks/cmd/corecheck -compose-files $(subst $(space),$(comma),$(strip $(COMPOSE_FILES))) \
	  -partitions $(or $(call envvar,PARTITIONS),16) -keep $(or $(call envvar,SNAPSHOT_KEEP),3) $(STAGE) $(CORECHECK_ARGS)
