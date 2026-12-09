# go-queue — Демо-сценарий для декана

Цель: за ~7 минут показать, что продукт **работает под нагрузкой, переживает сбои и рестарт**.
Всё локально, без фронта — через CLI, curl и метрики.

## Подготовка (до показа)

```bash
go run ./cmd/server
```
В логе видно: воркеры стартовали, очередь пуста, сервер на `:8080`.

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
curl localhost:8080/metrics | findstr queue
```
**Говорим:** очередь ограничена, при переполнении включается backpressure — producer ждёт,
а не падает с OOM. Метрика глубины очереди это показывает.

## 3. Отказ внешней зависимости — circuit breaker (2 мин)

Включить «сломанный» режим обработчика (флаг `DEMO_FAIL=1` или эндпоинт-переключатель):
```bash
curl -X POST localhost:8080/v1/demo/fail -d '{"on":true}'
```
Отправить пачку задач → в логах видно: breaker переходит в `open`, задачи уходят в backoff
с jitter, воркеры **не зависают**. Метрика `breaker_state`.
Выключить: `{"on":false}` → breaker `half-open` → `closed`, задачи доезжают.

**Говорим:** упавший апстрим не роняет систему; ретраи и breaker изолируют сбой.

## 4. Рестарт не теряет задачи (2 мин)

1. Включить «медленный» режим (`DEMO_SLOW`), отправить N задач.
2. `Ctrl+C` (или `taskkill`) во время исполнения — видим graceful shutdown + дренаж.
3. Снова `go run ./cmd/server` — в логе **recovery**: незавершённые задачи подняты из SQLite
   и доисполнены.

**Говорим:** процесс переживает kill — durability через SQLite + recovery. Это и есть
отказоустойчивость.

## 5. Метрики (30 сек)

```bash
curl localhost:8080/metrics | findstr goqueue
```
Принято / выполнено / провалено, длительность (histogram), глубина очереди, активные воркеры,
состояние breaker.

## Итог для декана

- **Конкурентность:** bounded pool, `context`, backpressure, `errgroup`.
- **Отказоустойчивость:** ретраи+backoff, circuit breaker, graceful shutdown, durable recovery.
- **Наблюдаемость:** метрики, health/ready.
- **Продукт:** полезный паттерн, публикуемый в open-source, запуск за 3 команды.
