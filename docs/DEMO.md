# go-queue — Демо-сценарий для декана

Цель: за ~7 минут показать, что продукт **работает под нагрузкой, переживает сбои и рестарт**.
Всё локально, без фронта — через CLI, curl и метрики.

## Подготовка (до показа)

```bash
# вариант 1: локально (данные в ./data/go-queue.db)
go run ./cmd/server

# вариант 2: в Docker
docker compose up --build
```
В логе видно: воркеры стартовали, очередь пуста, сервер на `:8080`.

Для чистой демонстрации очереди без rate limit запускай с `RATE_LIMIT_RPS=0`
(по умолчанию лимит 100 rps — часть запросов из шага 2 получит `429`).

## 1. Базовая работа (1 мин)

```bash
curl -X POST localhost:8080/v1/jobs -H "Content-Type: application/json" \
  -d '{"type":"demo","payload":{"n":1}}'
curl localhost:8080/v1/jobs/<id>     # status: queued → done
```
**Говорим:** задача принята по HTTP, сохранена durable, исполнена воркером.

## 2. Нагрузка и backpressure (1–2 мин)

```bash
for i in $(seq 1 200); do
  curl -s -X POST localhost:8080/v1/jobs -H "Content-Type: application/json" \
    -d '{"type":"demo","payload":{"n":'$i'}}' >/dev/null &
done; wait
curl localhost:8080/metrics | findstr goqueue
```
**Говорим:** очередь ограничена (`QUEUE_SIZE`), при переполнении `Enqueue` блокируется
(backpressure) — producer ждёт, а не падает с OOM; `goqueue_queue_depth` это показывает.
При стандартном `RATE_LIMIT_RPS=100` часть запросов вернёт `429` — это работа лимитера,
а не сбой; `goqueue_requests_rate_limited_total` в метриках.

## 3. Отказ внешней зависимости — circuit breaker (2 мин)

Включить «сломанный» режим обработчика:
```bash
curl -X POST localhost:8080/v1/demo/fail -d '{"on":true}'
```
Отправить пачку задач → в логах видно: после 3 ошибок breaker переходит в `open`,
дальнейшие задачи **откладываются без расхода попыток** (`attempts` не растёт),
воркеры **не зависают**. Метрика `goqueue_breaker_state` = 2.
Выключить: `{"on":false}` → через cooldown 3s breaker `half-open` → `closed`, задачи доезжают.

**Говорим:** упавший апстрим не роняет систему; ретраи и breaker изолируют сбой.

## 4. Рестарт не теряет задачи (2 мин)

1. Включить «медленный» режим: `curl -X POST localhost:8080/v1/demo/slow -d '{"on":true}'`,
   отправить N задач.
2. `Ctrl+C` (или `docker stop`) во время исполнения — видим graceful shutdown: `/readyz` → 503,
   `workers drained`, `stopped cleanly`.
   Жёсткий сбой: `docker kill` / `taskkill /f`.
3. Снова запустить — в логе **`recovered jobs from store`**: незавершённые задачи подняты из
   SQLite и доисполнены.

**Говорим:** процесс переживает kill — durability через SQLite + recovery. Это и есть
отказоустойчивость.

## 5. Метрики (30 сек)

```bash
curl localhost:8080/metrics | findstr goqueue
```
`goqueue_jobs_accepted_total`, `goqueue_jobs_completed_total{result=...}`, длительность
(histogram), `goqueue_queue_depth`, `goqueue_workers_active`, `goqueue_breaker_state`.

## Итог для декана

- **Конкурентность:** bounded pool, `context`, backpressure, goroutine-таймеры ретраев.
- **Отказоустойчивость:** ретраи+backoff, circuit breaker, graceful shutdown, durable recovery.
- **Наблюдаемость:** метрики, health/ready.
- **Продукт:** полезный паттерн, публикуемый в open-source, запуск за 3 команды.
