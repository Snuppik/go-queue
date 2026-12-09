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
| `payload` | object | нет         | произвольный JSON для обработчика |

**Ответы**
- `202 Accepted` — задача принята:
  ```json
  { "id": "8f1c...", "status": "queued" }
  ```
- `200 OK` — задача с таким `Idempotency-Key` уже существует (возвращается исходная):
  ```json
  { "id": "8f1c...", "status": "done", "duplicate": true }
  ```
- `400 Bad Request` — невалидное тело / неизвестный `type`.
- `429 Too Many Requests` — сработал rate limiter.
- `503 Service Unavailable` — идёт graceful shutdown.

## GET /v1/jobs/{id}

Статус задачи.

**Ответ `200`**
```json
{
  "id": "8f1c...",
  "type": "email",
  "status": "running",
  "attempts": 1,
  "created_at": "2026-12-09T10:00:00Z",
  "updated_at": "2026-12-09T10:00:03Z"
}
```
- `404` — задачи нет.

`status`: `queued` | `running` | `done` | `failed`.

## GET /v1/jobs

Список задач (для демо/отладки), фильтр по статусу.

```
GET /v1/jobs?status=failed&limit=50
```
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

## Идемпотентность

Если передан `Idempotency-Key`, повторный `POST` с тем же ключом **не** создаёт новую
задачу, а возвращает существующую (`duplicate: true`). Реализовано уникальным индексом в
SQLite + обработкой конфликта.
