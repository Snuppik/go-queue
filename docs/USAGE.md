# go-queue — Сценарии использования

Практические примеры работы с очередью: от базовой постановки задачи до
имитации сбоев, ретраев, circuit breaker и восстановления после рестарта.

Базовый URL: `http://localhost:8080`
Формат данных: JSON (`Content-Type: application/json`).

> Во всех примерах `<id>` — это UUID задачи, который возвращает `POST /v1/jobs`.
> В bash угловые скобки — это редирект, поэтому подставляйте реальный ID **без** `< >`.

---

## 0. Подготовка

Запуск сервера локально:

```bash
go run ./cmd/server
```

Или в Docker:

```bash
docker compose up --build
```

CLI-справка со всеми переменными и примерами:

```bash
go run ./cmd/server -h
```

В логе при старте видно: воркеры стартовали, очередь пуста, сервер слушает `:8080`.

Проверка, что сервер жив:

```bash
curl http://localhost:8080/healthz     # 200
curl http://localhost:8080/readyz      # 200 (503 во время shutdown / при проблемах с БД)
```

---

## 0.1. Настройка через переменные окружения

Программа не имеет CLI-флагов — вся конфигурация задаётся **переменными окружения**.
Все параметры имеют значения по умолчанию, поэтому запуск `go run ./cmd/server` работает
без настройки.

| Переменная          | По умолчанию         | Описание                                                       |
|---------------------|----------------------|----------------------------------------------------------------|
| `ADDR`              | `:8080`              | Адрес и порт HTTP-сервера (например `127.0.0.1:9090`)           |
| `WORKERS`           | `4`                  | Число воркеров (goroutine), исполняющих задачи                 |
| `QUEUE_SIZE`        | `1024`               | Ёмкость in-memory очереди (буфер канала)                       |
| `DB_PATH`           | `./data/go-queue.db` | Путь к файлу SQLite (каталог создаётся автоматически)          |
| `MAX_ATTEMPTS`      | `5`                  | Максимум попыток на задачу; после — статус `failed`            |
| `SHUTDOWN_TIMEOUT`  | `10s`                | Сколько ждать дренажа очереди при остановке (Go duration)     |
| `RATE_LIMIT_RPS`    | `100`                | Лимит приёма задач, req/s (token bucket); `0` — выключен        |
| `DEMO_FAIL`         | `0`                  | `1` — стартовать с включённым fail-режимом демо-обработчика    |
| `DEMO_SLOW`         | `0`                  | `1` — стартовать с включённой задержкой демо-обработчика       |

Примеры запуска с настройками:

```bash
# отключить rate limit (удобно для нагрузочных примеров)
RATE_LIMIT_RPS=0 go run ./cmd/server

# больше воркеров и очередь
WORKERS=8 QUEUE_SIZE=2048 go run ./cmd/server

# свой адрес и путь к БД
ADDR=127.0.0.1:9090 DB_PATH=./tmp/test.db go run ./cmd/server
```

В PowerShell (Windows) переменные задаются так:

```powershell
$env:WORKERS = "8"
$env:RATE_LIMIT_RPS = "0"
go run ./cmd/server
```

> **Примечание.** Переменные `DEMO_FAIL` / `DEMO_SLOW` можно переключать и на лету
> через HTTP-эндпоинты `/v1/demo/fail` и `/v1/demo/slow` (см. разделы 6–7).

---

## 0.2. Формат вывода: JSON или human-readable

API совместим с двумя форматам вывода. Выбор определяется заголовком `Accept`:

| `Accept`               | Формат вывода                                          |
|------------------------|--------------------------------------------------------|
| `*/*` или не задан     | **JSON** (по умолчанию, для программ и интеграций)     |
| `application/json`     | **JSON**                                               |
| `text/plain`           | **Человекочитаемый** (таблицы, эмодзи, отступы)        |

### Pretty-вывод задач

```bash
# Таблица всех задач
curl -H "Accept: text/plain" http://localhost:8080/v1/jobs

# Отдельная задача детально
curl -H "Accept: text/plain" http://localhost:8080/v1/jobs/<id>
```

Пример таблицы:

```
ID           TYPE  STATUS  ATTEMPTS  CREATED
--           ----  ------  --------  -------
e9ac6f01...  demo  ✅ done  1         08:46:12
dcdc1bc4...  demo  ✅ done  1         08:24:09

Total: 2 job(s)
```

Пример детальной карточки задачи:

```
  ID:          e9ac6f01-3c88-43cb-a0d9-50889774da39
  Type:        demo
  Status:      ✅ done
  Attempts:    1
  Payload:     {"test":1}
  Next Run:    2026-12-20 08:46:12
  Created:     2026-12-20 08:46:12
  Updated:     2026-12-20 08:46:12
```

Статусы отображаются с эмодзи: ⏳ queued, 🔄 running, ✅ done, ❌ failed.

### Pretty-вывод метрик

Для `/metrics` **pretty-формат включён по умолчанию**:

```bash
# Pretty-сводка
curl http://localhost:8080/metrics

# Prometheus-формат (для scrape-инструментов)
curl -H "Accept: application/json" http://localhost:8080/metrics | grep goqueue
```

Пример pretty-сводки:

```
📊 go-queue metrics
──────────────────────────────────────────────────

  Accepted jobs:        135
  Completed jobs:       135

  Queue depth:          0
  Active workers:       0
  Circuit breaker:      closed
  Rate limited:         72
```

> Важно: для `/metrics` **логика инвертирована** относительно `/v1/jobs*`:
> текст — по умолчанию (удобно для человека), а `Accept: application/json` возвращает
> стандартный Prometheus-формат (нужен для Grafana/Prometheus).

### Идемпотентность + pretty

При повторном `POST` с `Idempotency-Key` и `Accept: text/plain` вернётся pretty-карточка
существующей задачи (вместо JSON с `duplicate: true`).

---

## 1. Поставить задачу и посмотреть статус

**Создать задачу:**

```bash
curl -X POST http://localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"demo","payload":{"hello":"world"}}'
```

Ответ:

```json
{"id":"3e9b8187-2c51-419a-9db9-17039a348573","status":"queued"}
```

**Проверить статус** (подставьте свой ID):

```bash
curl http://localhost:8080/v1/jobs/3e9b8187-2c51-419a-9db9-17039a348573
```

Ответ (по мере исполнения `status` меняется `queued` → `running` → `done`):

```json
{
  "id": "3e9b8187-2c51-419a-9db9-17039a348573",
  "type": "demo",
  "payload": {"hello":"world"},
  "status": "done",
  "attempts": 1,
  "created_at": "2026-12-19T10:00:00Z",
  "updated_at": "2026-12-19T10:00:01Z"
}
```

**Задача обеспечивает тип `type` из зарегистрированных:**
`demo`, `email` (оба обрабатываются demo-обработчиком).

---

## 2. Идемпотентность (не создавать дубли)

Передайте заголовок `Idempotency-Key` — повторный POST с тем же ключом вернёт
существующую задачу, а не создаст новую:

```bash
curl -X POST http://localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-42" \
  -d '{"type":"email","payload":{"to":"user@example.com"}}'
```

Повторный запрос с тем же ключом:

```json
{"id":"...","status":"done","duplicate":true}
```

---

## 3. Список задач и фильтры

```bash
# все задачи (до 50)
curl "http://localhost:8080/v1/jobs?limit=50"

# только упавшие
curl "http://localhost:8080/v1/jobs?status=failed"

# только завершённые
curl "http://localhost:8080/v1/jobs?status=done"

# только задачи типа email
curl "http://localhost:8080/v1/jobs?type=email"

# комбинированный фильтр: статус + тип
curl "http://localhost:8080/v1/jobs?status=done&type=demo"
```

Возможные статусы: `queued` | `running` | `done` | `failed`.

**Параметры фильтрации:**

| Параметр | Значения                              | Описание           |
|----------|---------------------------------------|--------------------|
| `status` | `queued`, `running`, `done`, `failed` | Фильтр по статусу  |
| `type`   | `demo`, `email`                       | Фильтр по типу     |
| `limit`  | целое > 0 (макс. 1000)                | Максимум задач     |

Невалидные значения возвращают `400 Bad Request`.

> Не путайте с переменными окружения `WORKERS`/`QUEUE_SIZE` — это параметры запуска сервера,
> а не HTTP-фильтры.

---

## 4. Нагрузка и backpressure

Очередь ограничена (`QUEUE_SIZE`). При переполнении `POST` блокируется
(backpressure) — producer ждёт, а не падает с OOM.

```bash
for i in $(seq 1 200); do
  curl -s -X POST http://localhost:8080/v1/jobs \
    -H "Content-Type: application/json" \
    -d '{"type":"demo","payload":{"n":'$i'}}' >/dev/null &
done; wait
```

Глубину очереди и активность воркеров видно в метриках:

```bash
curl -s http://localhost:8080/metrics | grep goqueue
```

> При стандартном `RATE_LIMIT_RPS=100` часть запросов вернёт `429 Too Many Requests`.
> Это работа rate limiter'а, а не сбой. Запустите с `RATE_LIMIT_RPS=0`, если лимит не нужен.

---

## 5. Ретраи с backoff

Если задача упала, она перезапускается с экспоненциальным backoff + jitter
до `MAX_ATTEMPTS` попыток (по умолчанию 5). После исчерпания лимита — статус `failed`.

Посмотреть, сколько попыток уже сделано:

```bash
curl http://localhost:8080/v1/jobs/<id>
```

Поле `attempts` растёт с каждой попыткой. В метриках — исходы:

```bash
curl -s http://localhost:8080/metrics | grep goqueue_jobs_completed_total
```

(`result` = `done` | `retry` | `deferred` | `failed`)

---

## 6. Circuit breaker — имитация отказов внешнего сервиса

Включить «сломанный» режим обработчика:

```bash
curl -X POST http://localhost:8080/v1/demo/fail -d '{"on":true}'
```

Отправить задачи:

```bash
for i in $(seq 1 10); do
  curl -s -X POST http://localhost:8080/v1/jobs \
    -H "Content-Type: application/json" \
    -d '{"type":"demo","payload":{"n":'$i'}}' >/dev/null
done
```

Что происходит: после 3 ошибок breaker переходит в `open`. Дальнейшие задачи
**откладываются без расхода попытки** (`attempts` не растёт), воркеры не зависают.

Проверить состояние breaker'а:

```bash
curl -s http://localhost:8080/metrics | grep goqueue_breaker_state
# 0 = closed, 1 = half-open, 2 = open
```

Выключить «поломку»:

```bash
curl -X POST http://localhost:8080/v1/demo/fail -d '{"on":false}'
```

Через cooldown (~3s) breaker перейдёт `half-open` → `closed`, задачи доедут.

---

## 7. Имитация медленного обработчика

```bash
curl -X POST http://localhost:8080/v1/demo/slow -d '{"on":true}'
```

Каждая задача теперь выполняется ~300ms — удобно, чтобы увидеть `running` и
проверить graceful shutdown / recovery.

Выключить:

```bash
curl -X POST http://localhost:8080/v1/demo/slow -d '{"on":false}'
```

---

## 8. Graceful shutdown и восстановление после рестарта

1. Включите медленный режим (см. выше) и отправьте несколько задач.
2. Остановите сервер во время исполнения: `Ctrl+C` (локально) или `docker stop`.
   В логе: `/readyz` → 503, `workers drained`, `stopped cleanly`.
3. Запустите снова — в логе **`recovered jobs from store`**: незавершённые задачи
   подняты из SQLite и доисполнены.

Жёсткий сбой для проверки durability:

```bash
# локально (Linux/WSL) — убить процесс
pkill -9 server

# Windows
taskkill /F /IM server.exe
```

После повторного запуска задачи всё равно восстановятся из `data/go-queue.db`.

---

## 9. Метрики и наблюдаемость

```bash
curl -s http://localhost:8080/metrics | grep goqueue
```

| метрика                                | смысл                                         |
|----------------------------------------|-----------------------------------------------|
| `goqueue_jobs_accepted_total`          | принято задач                                 |
| `goqueue_jobs_completed_total{result}` | исходы: `done`, `retry`, `deferred`, `failed` |
| `goqueue_job_duration_seconds`         | длительность попытки (histogram)              |
| `goqueue_requests_rate_limited_total`  | отклонено rate limiter'ом                     |
| `goqueue_queue_depth`                  | задач в in-memory очереди                     |
| `goqueue_workers_active`               | воркеров выполняют задачу сейчас              |
| `goqueue_breaker_state`                | 0=closed, 1=half-open, 2=open                 |

Служебные эндпоинты:

| путь       | назначение                                   |
|------------|----------------------------------------------|
| `/healthz` | liveness — процесс жив                       |
| `/readyz`  | readiness — готов принимать (503 при дренаже) |
| `/metrics` | Prometheus-метрики                           |

---

## 10. Типовые коды ответов

| код | когда                                                        |
|-----|--------------------------------------------------------------|
| 202 | задача принята                                               |
| 200 | дубликат по `Idempotency-Key`                                |
| 400 | невалидное тело / неизвестный `type` / `payload` не объект   |
| 404 | задача не найдена                                            |
| 429 | сработал rate limiter (есть заголовок `Retry-After`)         |
| 503 | идёт graceful shutdown или очередь/БД недоступны             |
