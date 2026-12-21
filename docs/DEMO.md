# go-queue — Демо-сценарий для декана

Цель: за ~7–8 минут показать, что продукт **работает под нагрузкой, переживает сбои
и рестарт**, и при этом **удобно управляется** (CLI-справка, фильтры, читаемый вывод).
Всё локально, без фронта — через CLI, curl и метрики.

> **Про фильтр вывода.** API отдаёт два формата: JSON (по умолчанию) и
> читаемый текст (добавь `Accept: text/plain`). Для `/metrics` наоборот:
> текст — по умолчанию, а `Accept: application/json` даёт Prometheus-формат.
>
> **Про `grep` vs `findstr`.** Демо запускается в bash/WSL — там фильтр строк это
> `grep`. В Windows cmd/PowerShell аналог — `findstr`. Но с новым читаемым выводом
> метрик `grep` уже не нужен: `/metrics` и так отдаёт сводку для человека.

---

## Подготовка (до показа)

Запуск локально:

```bash
go run ./cmd/server
```

Или в Docker:

```bash
docker compose up --build
```

Для чистой демонстрации очереди без rate limit запускай с `RATE_LIMIT_RPS=0`
(по умолчанию лимит 100 rps — часть запросов из шага 2 получит `429`).

```bash
RATE_LIMIT_RPS=0 go run ./cmd/server
```

В логе видно: воркеры стартовали, очередь пуста, сервер на `:8080`.

---

## 0. CLI-справка (30 сек) — «uprogramma настраивается без кода»

Показать, что у продукта есть справка и понятная конфигурация:

```bash
go run ./cmd/server -h
```

**Говорим:** вся настройка через переменные окружения, есть встроенная справка —
`-h`/`--help` показывает все флаги, переменные, примеры запуска и список API.
Это признак «продукта», а не сырого скрипта.

---

## 1. Базовая работа + читаемый вывод (1 мин)

Создать задачу (JSON-ответ по умолчанию):

```bash
curl -X POST localhost:8080/v1/jobs -H "Content-Type: application/json" \
  -d '{"type":"demo","payload":{"n":1}}'
```

Тот же запрос, но **красивый вывод** — добавить `Accept: text/plain`:

```bash
curl -X POST localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -H "Accept: text/plain" \
  -d '{"type":"demo","payload":{"n":1}}'
```

Увидим карточку задачи:

```
  ID:          3e9b8187-...
  Type:        demo
  Status:      ⏳ queued
  Attempts:    0
  Payload:     {"n":1}
  ...
```

Проверить статус (тоже красиво):

```bash
curl -H "Accept: text/plain" localhost:8080/v1/jobs/<id>
```

`status` меняется `queued` → `running` → `done` (с эмодзи ✅).

**Говорим:** задача принята по HTTP, сохранена durable, исполнена воркером.
Пользователь видит не «сырой JSON», а читаемую карточку со статусом.

---

## 2. Список задач и фильтры (1 мин) — «умная навигация»

Обычный список (JSON):

```bash
curl "localhost:8080/v1/jobs?limit=5"
```

Тот же список **таблицей** (удобно читать):

```bash
curl -H "Accept: text/plain" "localhost:8080/v1/jobs?limit=10"
```

```
ID           TYPE  STATUS  ATTEMPTS  CREATED
--           ----  ------  --------  -------
3e9b8187...  demo  ✅ done  1         10:30:15
...
Total: 10 job(s)
```

**Фильтры** — по статусу и по типу задачи:

```bash
# только завершённые
curl -H "Accept: text/plain" "localhost:8080/v1/jobs?status=done"

# только тип email
curl -H "Accept: text/plain" "localhost:8080/v1/jobs?type=email"

# комбинация: завершённые задачи типа demo
curl -H "Accept: text/plain" "localhost:8080/v1/jobs?status=done&type=demo"
```

Невалидный фильтр → понятная ошибка:

```bash
curl "localhost:8080/v1/jobs?type=bogus"
# {"error":"invalid type filter"}
```

**Говорим:** можно фильтровать поток задач по статусу и типу, валидация на входе,
вывод подстраивается под человека (таблица) и под машину (JSON).

---

## 3. Нагрузка и backpressure (1–2 мин)

```bash
for i in $(seq 1 200); do
  curl -s -X POST localhost:8080/v1/jobs -H "Content-Type: application/json" \
    -d '{"type":"demo","payload":{"n":'$i'}}' >/dev/null &
done; wait
```

Посмотреть метрики — **читаемая сводка** (grep не нужен):

```bash
curl localhost:8080/metrics
```

```
📊 go-queue metrics
──────────────────────────────────────────────────
  Accepted jobs:        201
  Completed jobs:       201
  Queue depth:          0
  Active workers:       0
  Circuit breaker:      closed
  Rate limited:         72
```

Если нужен именно Prometheus-формат (для Grafana):

```bash
curl -H "Accept: application/json" localhost:8080/metrics | grep goqueue
```

**Говорим:** очередь ограничена (`QUEUE_SIZE`), при переполнении `Enqueue` блокируется
(backpressure) — producer ждёт, а не падает с OOM; `Queue depth` это показывает.
При `RATE_LIMIT_RPS=100` часть запросов вернёт `429` — это работа лимитера, не сбой
(видно в `Rate limited`).

---

## 4. Отказ внешней зависимости — circuit breaker (2 мин)

Включить «сломанный» режим обработчика:

```bash
curl -X POST localhost:8080/v1/demo/fail -d '{"on":true}'
```

Отправить пачку задач:

```bash
for i in $(seq 1 10); do
  curl -s -X POST localhost:8080/v1/jobs -H "Content-Type: application/json" \
    -d '{"type":"demo","payload":{"n":'$i'}}' >/dev/null
done
```

Посмотреть состояние breaker'а — **красиво**:

```bash
curl localhost:8080/metrics
```

Теперь в сводке: `Circuit breaker: open`.

В логах видно: после 3 ошибок breaker переходит в `open`, дальнейшие задачи
**откладываются без расхода попыток** (`attempts` не растёт), воркеры **не зависают**.

Выключить «поломку»:

```bash
curl -X POST localhost:8080/v1/demo/fail -d '{"on":false}'
```

Через cooldown 3s breaker `half-open` → `closed`, задачи доезжают (видно в сводке метрик).

**Говорим:** упавший апстрим не роняет систему; ретраи и breaker изолируют сбой.
Состояние breaker'а видно в метриках одной строкой.

---

## 5. Рестарт не теряет задачи (2 мин)

1. Включить «медленный» режим:
   ```bash
   curl -X POST localhost:8080/v1/demo/slow -d '{"on":true}'
   ```
   отправить N задач.
2. `Ctrl+C` (или `docker stop`) во время исполнения — видим graceful shutdown:
   `/readyz` → 503, `workers drained`, `stopped cleanly`.
   Жёсткий сбой: `docker kill` / `taskkill /f`.
3. Снова запустить — в логе **`recovered jobs from store`**: незавершённые задачи
   подняты из SQLite и доисполнены. Проверить список:
   ```bash
   curl -H "Accept: text/plain" "localhost:8080/v1/jobs?status=done"
   ```

**Говорим:** процесс переживает kill — durability через SQLite + recovery.
Это и есть отказоустойчивость.

---

## 6. Итоговая сводка метрик (30 сек)

```bash
curl localhost:8080/metrics
```

Одной читаемой сводкой показываем: принято/выполнено задач, глубину очереди,
активные воркеры, состояние breaker'а, отклонено rate limiter'ом.

---

## Итог

- **Конкурентность:** bounded pool, `context`, backpressure, goroutine-таймеры ретраев.
- **Отказоустойчивость:** ретраи+backoff, circuit breaker, graceful shutdown, durable recovery.
- **Наблюдаемость:** метрики (читаемые и Prometheus), health/ready.
- **Удобство:** CLI-справка `-h`, фильтры по статусу/типу, читаемый вывод (`Accept: text/plain`).
- **Продукт:** полезный паттерн, публикуемый в open-source, запуск за 3 команды.
