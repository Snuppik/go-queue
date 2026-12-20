# go-queue — Архитектура

`go-queue` — отказоустойчивая очередь задач с worker-пулом. Задача принята по HTTP
сохраняется durable в SQLite, исполняется пулом воркеров, переживает рестарт процесса
и корректно дренируется при остановке.

## Цели

1. **Конкурентность.** Bounded worker pool, `context`-отмена, backpressure, goroutine-таймеры ретраев.
2. **Отказоустойчивость.** Ретраи с экспоненциальным backoff + jitter, circuit breaker
   для внешних вызовов, идемпотентность, graceful shutdown, восстановление из SQLite.
3. **Наблюдаемость.** Метрики Prometheus, `/healthz`, `/readyz`, структурированные логи.

## Компоненты

```
            HTTP (net/http ServeMux)
Client ──────────────►  API Layer  ──►  Queue (in-memory, bounded)  ──►  Worker Pool
                          │                    │                              │
                          │ durable log        │ recovery on boot             │ execute
                          ▼                    ▼                              ▼
                       SQLite  ◄──────── status update ◄──────────── Task Handler
```

### API Layer (`internal/api`)
Тонкий слой над `net/http` (стандартный `ServeMux` с method-patterns Go 1.22+).
Валидация, идемпотентность (по `Idempotency-Key`), rate limit, возврат `202 Accepted`
с ID задачи. Panic в обработчике перехватывается middleware → `500`. Не содержит бизнес-логики.

### Queue (`internal/queue`)
In-memory очередь с ограниченной ёмкостью. Реализована поверх буферизованного канала
обёрткой, дающей:
- `Enqueue(ctx, job) error` — блокируется при переполнении (backpressure), отменяется по ctx;
  возвращает `ErrClosed`, если очередь закрывается;
- `Dequeue(ctx) (Job, bool)` — отдаёт задачу или `false` при закрытии/отмене;
- `Close()` — закрывает вход, позволяет дренажу отработать остаток; идемпотентен и безопасен
  при конкурентном `Enqueue` (сначала закрывается `Done()`, затем канал задач).

Queue — единственное место, где конкурентность «касается» памяти. Всё остальное — вокруг.

### Durability / Store (`internal/store`)
SQLite в режиме WAL. Таблица `jobs`:

| колонка        | назначение                                  |
|----------------|---------------------------------------------|
| `id`           | UUID задачи                                 |
| `idempotency`  | ключ дедупликации (уникальный индекс)       |
| `type`         | тип задачи (роутинг к обработчику)          |
| `payload`      | JSON-аргументы                              |
| `status`       | queued / running / done / failed            |
| `attempts`     | число попыток                               |
| `next_run`     | время следующей попытки (для backoff)       |
| `created/updated` | таймстемпы                               |

При старте `Recover()` сбрасывает `running` → `queued` (прерванные задачи) и возвращает все
задачи в статусе `queued`; `main` заново кладёт их в in-memory очередь. Так процесс «переживает» kill.
Пустой `idempotency` хранится как `NULL`, чтобы UNIQUE-индекс не мешал задачам без ключа.
Соединение с SQLite одно (`SetMaxOpenConns(1)`) + `busy_timeout` — сериализация записи без
`SQLITE_BUSY` при нескольких воркерах.

### Worker Pool (`internal/worker`)
N воркеров, стартуются с отдельным `workCtx` (независимым от сигнала остановки, чтобы
успеть дренировать очередь). Каждый:
1. `Dequeue(ctx)`;
2. помечает `running` в SQLite (`attempts+1`);
3. выполняет через **Handler** с защитой `panic` → `recover`;
4. успех → `done`;
5. ошибка → `MarkFailedOrRetry`: при `attempts < maxAttempts` статус `queued` + `next_run`
   (backoff + jitter), при достижении лимита → `failed`;
6. `resilience.ErrOpen` (breaker открыт, обработчик не выполнялся) → `MarkDeferred`:
   возврат в `queued` **без расхода попытки** (`attempts-1`).

Ретрай не блокирует воркер: `retryLater` запускает горутину с таймером, которая по истечении
задержки заново кладёт задачу в очередь (или завершается при `ctx.Done()` / закрытии очереди).
Все горутины ретраев учитываются в `sync.WaitGroup` пула.

### Resilience (`internal/resilience`)
- **Retry/backoff:** `Backoff(attempt) → duration` — экспонента `500ms·2^(n-1)` с потолком `30s`
  и full jitter в диапазоне `[d/2, d]`.
- **Circuit breaker:** состояния closed → open → half-open, порог 3 ошибки, cooldown 3s.
  В half-open пропускает только одну пробу (`probing`). Открытый breaker возвращает `ErrOpen` →
  задача откладывается, воркеры не сжигаются.
- **Rate limiter:** `TokenBucket` (burst = rate, rps из конфига; `0` — выключен).

### Observability (`internal/observ`)
Prometheus-метрики: принятые/выполненные/проваленные задачи, длительность (histogram),
глубина очереди, состояние breaker'а, активные воркеры. `/metrics` через `promhttp`.

## Жизненный цикл и graceful shutdown

1. SIGINT/SIGTERM → срабатывает сигнальный `context`; `workCtx` воркеров остаётся живым.
2. `api.SetDraining()` → `/readyz` отдаёт 503, новые `POST /v1/jobs` отклоняются.
3. `srv.Shutdown(shutdownCtx)` дожидается активных HTTP-запросов в пределах `SHUTDOWN_TIMEOUT`.
4. `queue.Close()` → воркеры дренируют буфер и выходят; таймеры ретраев отменяются
   (задача остаётся `queued` в SQLite и восстановится при следующем старте).
5. `pool.Wait()` ждёт воркеров и горутины ретраев; при исчерпании оставшегося бюджета
   времени `cancelWork()` прерывает выполнение (незавершённые остаются `running` → `Recover`).
6. Закрытие БД, выход с кодом 0 (или 1, если HTTP-сервер упал / shutdown не удался).

## Модель конкурентности

- Сигнальный `context` управляет остановкой; `workCtx` — выполнением задач (отменяется только
  по таймауту дренажа). Это позволяет завершить начатые задачи, не принимая новые.
- Пул — фиксированное число goroutine-воркеров; ретраи — отдельные goroutine с таймером,
  все под одним `sync.WaitGroup`.
- Канал очереди — точка синхронизации producer/consumer; `Close` защищён `RWMutex` и
  закрывает `Done()` раньше канала, чтобы разблокировать отправителей без гонки send-on-closed.
- Доступ к SQLite — одно соединение `database/sql` (сериализация записи) + WAL для чтения.
- Состояние breaker'а, счётчики воркеров и очередь отдаются в метрики через `GaugeFunc`.

## Что НЕ входит в MVP (осознанно)

- Приоритеты задач, cron/расписание, дедлайны исполнения.
- Распределённость (несколько инстансов, распределённый lock).
- Аутентификация, TLS.
- GUI/фронтенд.

Это зафиксировано в `docs/ROADMAP.md` как «после защиты».
