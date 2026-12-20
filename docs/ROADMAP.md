# go-queue — Roadmap

> **Статус: MVP реализован.** Все пункты MVP закрыты и покрыты тестами
> (`go test -race ./...` зелёный), Docker-сборка и smoke-тесты пройдены.

Срок: **7 дней, ~1–2 часа в день (≈10–14 ч)**. Цель — рабочий MVP, который можно показать
декану и выложить в открытый репозиторий.

## Scope

**MVP (обязательно к защите):**
- HTTP API: `POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs`, служебные эндпоинты.
- Bounded worker pool, backpressure, `context`-отмена.
- SQLite durable-лог + recovery при старте.
- Ретраи с backoff+jitter, лимит попыток.
- Circuit breaker на «внешнем» вызове.
- Идемпотентность по `Idempotency-Key`.
- Graceful shutdown с дренажом.
- Prometheus-метрики, `/healthz`, `/readyz`.
- README + docs + демо-сценарий.

**Nice-to-have (если успеваем):** — всё реализовано
- Rate limiter на приём (token bucket, `RATE_LIMIT_RPS`, `0` — выключен).
- `docker compose` запуск (Dockerfile + docker-compose.yml).
- CI GitHub Actions (`.github/workflows/ci.yml`: vet + test -race + build).
- Несколько обработчиков `type` (`demo`, `email`) + runtime-переключатели `demo/fail`, `demo/slow`.

**После защиты (не в MVP):**
- Приоритеты, cron, дедлайны.
- Распределённость (несколько инстансов).
- Аутентификация, TLS, GUI.

## План по дням

| День | Задачи                                                                 | Артефакт                     |
|------|------------------------------------------------------------------------|------------------------------|
| 1    | Скелет: `go.mod`, структура пакетов, конфиг, `slog`, `cmd/server`      | компилируется пустой сервер  |
| 2    | `store`: SQLite схема, миграция, CRUD задач, `Recover()`               | тесты store                  |
| 3    | `queue` (bounded chan) + `worker` pool + handler-интерфейс, demo-job    | задачи исполняются in-memory |
| 4    | `api`: роуты, валидация, идемпотентность, rate limiter                 | `curl` создаёт/читает задачи |
| 5    | `resilience`: backoff, circuit breaker; ретраи в воркере; `observ`     | «ломаем зависимость» — живём |
| 6    | Graceful shutdown + recovery-демо, метрики, `/readyz`                   | рестарт не теряет задачи     |
| 7    | README/docs финал, `-race` тесты, демо-сценарий, полировка CLI-логов    | готово к показу и пушу       |

## Критерии готовности (Definition of Done)

- `go build ./...` и `go test -race ./...` — зелёные.
- Демо-сценарий из `docs/DEMO.md` проходит целиком.
- README позволяет стороннему человеку запустить за 3 команды.
- Нет секретов/агентских файлов в репозитории (см. `.gitignore`).
