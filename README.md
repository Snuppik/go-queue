# go-queue

Отказоустойчивая очередь задач с worker-пулом на Go. Принимает задачи по HTTP, исполняет
пулом воркеров с ретраями и circuit breaker, **переживает рестарт** (durable SQLite) и
корректно дренируется при остановке. Написана, чтобы показать практическую конкурентность
и отказоустойчивую архитектуру без внешних сервисов.

> Демонстрационный проект к учебной практике. Всё работает локально, без Redis/Kafka.

## Возможности

- **Bounded worker pool** с backpressure и отменой через `context`.
- **Durable-очередь**: задача пишется в SQLite (WAL) до исполнения; при старте незавершённые
  задачи восстанавливаются → процесс переживает `kill`.
- **Ретраи** с экспоненциальным backoff + jitter и лимитом попыток.
- **Circuit breaker** для внешних вызовов: упавший апстрим не сжигает воркеров.
- **Идемпотентность** приёма по `Idempotency-Key`.
- **Graceful shutdown** с дренажом очереди.
- **Prometheus-метрики** и `/healthz` / `/readyz`.
- Читаемый CLI-вывод (структурированные логи).

## Стек

| Слой            | Выбор                                  | Почему                                       |
|-----------------|----------------------------------------|----------------------------------------------|
| Язык            | Go                                     | конкурентность из коробки                    |
| HTTP            | `net/http` (stdlib ServeMux, Go 1.22+) | минимализм, без лишних зависимостей          |
| Хранилище       | `modernc.org/sqlite` (чистый Go, WAL)  | без CGO, один файл, без внешнего сервиса     |
| Метрики         | `prometheus/client_golang`             | стандарт наблюдаемости                       |
| Логи            | `log/slog`                             | структурированные логи в stdlib              |
| Тесты           | `testing` + `-race`                    | проверка конкурентности                      |

## Быстрый старт

```bash
# 1. зависимости
go mod download

# 2. запуск (данные в ./data/go-queue.db)
go run ./cmd/server

# 3. в другом терминале — отправить задачу
curl -X POST http://localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"demo","payload":{"hello":"world"}}'

# 4. статус
curl http://localhost:8080/v1/jobs/<id>
```

Метрики: `curl http://localhost:8080/metrics`.

## Запуск в Docker

```bash
docker compose up --build
```

Данные хранятся в named-volume `goqueue-data` (`/data/go-queue.db`). Контейнер работает
от непривилегированного пользователя, healthcheck бьёт в `/healthz`.
Остановка через `docker stop` отправляет SIGTERM → graceful drain.

## Тесты

```bash
go test ./...            # все тесты
go vet ./...             # статический анализ
```

Детектор гонок требует CGO (нужен C-компилятор):

```bash
# Linux/macOS
CGO_ENABLED=1 go test -race ./...

# без локального gcc — в Docker
docker run --rm -v "$PWD":/src -w /src golang:1.26-alpine \
  sh -c "apk add --no-cache gcc musl-dev && CGO_ENABLED=1 go test -race ./..."
```

CI (`.github/workflows/ci.yml`) гоняет `vet`, `test -race` и `build` на каждый push/PR.

## Демо-режимы

Для показа сбоев есть runtime-переключатели (только для `type: "demo"`/`"email"`):

```bash
# «внешняя зависимость упала» / восстановилась
curl -X POST localhost:8080/v1/demo/fail -d '{"on":true}'
# искусственная задержка обработки
curl -X POST localhost:8080/v1/demo/slow -d '{"on":true}'
```

Либо переменные окружения `DEMO_FAIL=1` / `DEMO_SLOW=1` на старте. Подробный сценарий —
в [`docs/DEMO.md`](docs/DEMO.md).

## Конфигурация

Переменные окружения (все с дефолтами):

| переменная          | по умолчанию        | смысл                          |
|---------------------|---------------------|--------------------------------|
| `ADDR`              | `:8080`             | адрес HTTP                     |
| `WORKERS`           | `4`                 | число воркеров                 |
| `QUEUE_SIZE`        | `1024`              | ёмкость in-memory очереди      |
| `DB_PATH`           | `./data/go-queue.db`| путь к SQLite                  |
| `MAX_ATTEMPTS`      | `5`                 | лимит попыток на задачу        |
| `SHUTDOWN_TIMEOUT`  | `10s`               | таймаут дренажа                |
| `RATE_LIMIT_RPS`    | `100`               | лимит приёма задач (`0` — выключен) |
| `DEMO_FAIL`         | `0`                 | `1` — стартовать с включённым fail-режимом демо |
| `DEMO_SLOW`         | `0`                 | `1` — стартовать с включённой задержкой демо    |

## Документация

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — устройство и модель конкурентности.
- [`docs/API.md`](docs/API.md) — HTTP API.
- [`docs/USAGE.md`](docs/USAGE.md) — сценарии использования (от базовой задачи до сбоев и восстановления).
- [`docs/ROADMAP.md`](docs/ROADMAP.md) — план по дням, MVP vs после защиты.
- [`docs/DEMO.md`](docs/DEMO.md) — сценарий показа декану.

## Лицензия

MIT.
