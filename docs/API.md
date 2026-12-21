# go-queue — HTTP API

Базовый URL: `http://localhost:8080`

Все ответы — `application/json`. Ошибки — единая форма:
```json
{ "error": "текст ошибки" }
```

## POST /v1/jobs

Принимает задачу в очередь.

**Запрос**
```http
POST /v1/jobs
Content-Type: application/json
Idempotency-Key: <опционально, строка>

{
  "type": "email",
  "payload": { "to": "user@example.com", "subject": "hi" }
}
```

| поле      | тип    | обязательно | описание                          |
|-----------|--------|-------------|-----------------------------------|
| `type`    | string | да          | тип задачи (зарегистрированный)   |
| `payload` | object | нет         | произвольный JSON-объект (по умолчанию `{}`) |

Зарегистрированные типы: `demo`, `email` (оба обрабатываются demo-обработчиком).
Тело ограничено 1 MiB.

**Ответы**
- `202 Accepted` — задача принята:
  ```json
  { "id": "8f1c...", "status": "queued" }
  ```
- `200 OK` — задача с таким `Idempotency-Key` уже существует (возвращается исходная):
  ```json
  { "id": "8f1c...", "status": "done", "duplicate": true }
  ```
- `400 Bad Request` — невалидное тело / неизвестный `type` / `payload` не объект.
- `429 Too Many Requests` — сработал rate limiter (есть заголовок `Retry-After`).
- `503 Service Unavailable` — идёт graceful shutdown или очередь недоступна.

## GET /v1/jobs/{id}

Статус задачи.

**Ответ `200`**
```json
{
  "id": "8f1c...",
  "type": "email",
  "payload": { "to": "user@example.com" },
  "status": "running",
  "attempts": 1,
  "next_run": "2026-12-09T10:00:00Z",
  "created_at": "2026-12-09T10:00:00Z",
  "updated_at": "2026-12-09T10:00:03Z"
}
```
- `404` — задачи нет.

`status`: `queued` | `running` | `done` | `failed`.

## GET /v1/jobs

Список задач (для демо/отладки), фильтр по статусу и типу.

```
GET /v1/jobs?status=failed&type=demo&limit=50
```

Параметры:
- `status` — фильтр по статусу (`queued` | `running` | `done` | `failed`)
- `type` — фильтр по типу задачи (`demo` | `email`)
- `limit` — максимальное число задач (по умолчанию 50, максимум 1000)

**Ответ `200`**
```json
{ "jobs": [ { "id": "...", "type": "...", "status": "failed", "attempts": 3 } ] }
```

## Служебные эндпоинты

| Метод | Путь        | Назначение                                              |
|-------|-------------|---------------------------------------------------------|
| GET   | `/healthz`  | Liveness: процесс жив. Всегда 200, если жив.            |
| GET   | `/readyz`   | Readiness: готов принимать. 503 при shutdown / БД down. |
| GET   | `/metrics`  | Prometheus-метрики.                                     |

## Демо-эндпоинты (только для показа)

Управляют demo-обработчиком (типы `demo` и `email`).

| Метод | Путь             | Тело            | Назначение                                   |
|-------|------------------|-----------------|----------------------------------------------|
| POST  | `/v1/demo/fail`  | `{"on": true}`  | Имитация недоступной внешней зависимости     |
| POST  | `/v1/demo/slow`  | `{"on": true}`  | Искусственная задержка обработки (300 ms)    |

Ответ `200` с текущим состоянием (`{"fail": true}` / `{"slow": true}`).

## Идемпотентность

Если передан `Idempotency-Key`, повторный `POST` с тем же ключом **не** создаёт новую
задачу, а возвращает существующую (`duplicate: true`). Реализовано уникальным индексом в
SQLite + обработкой конфликта (включая гонку двух одновременных запросов).

## Метрики

`GET /metrics` (формат Prometheus):

| метрика                              | тип       | смысл                                        |
|--------------------------------------|-----------|----------------------------------------------|
| `goqueue_jobs_accepted_total`        | counter   | принято задач                                |
| `goqueue_jobs_completed_total{result}` | counter | исходы: `done`, `retry`, `deferred`, `failed` |
| `goqueue_job_duration_seconds`       | histogram | длительность попытки выполнения              |
| `goqueue_requests_rate_limited_total`| counter   | отклонено rate limiter'ом                    |
| `goqueue_queue_depth`                | gauge     | задач в in-memory очереди                    |
| `goqueue_workers_active`             | gauge     | воркеров выполняют задачу сейчас             |
| `goqueue_breaker_state`              | gauge     | 0=closed, 1=half-open, 2=open                |
