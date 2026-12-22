# Сервис проверки объявлений

FastAPI-сервис. `POST /predict` принимает данные объявления и возвращает `true` при нарушении, `false` без нарушения.

Правило первого этапа: подтверждённый продавец нарушений не имеет, неподтверждённый получает `true` при `images_qty = 0`.

| is_verified_seller | images_qty | Ответ |
| --- | --- | --- |
| true | любое | false |
| false | 0 | true |
| false | 1 и больше | false |

Логика по слоям: HTTP-обработчики в `routers/predict.py` только валидируют запрос и вызывают сервисы, схемы в `schemas/predict.py`, бизнес-логика и bulkhead в `services/`, доступ к данным в `repositories/`, внешние зависимости в `clients/postgres`, `clients/redis` и `clients/kafka`, фоновые процессы в `jobs/`, наблюдаемость в `observability/`. Настройки внешних зависимостей читаются через функции `config.py` на каждом вызове, поэтому тесты могут менять переменные окружения.

Структура каталогов соответствует слоям из задания: `routers/` содержит HTTP-маршруты, `schemas/` — модели запросов и ответов, `jobs/` — фоновые процессы и задания по расписанию, `clients/` — клиенты PostgreSQL, Redis и Kafka, `repositories/` — репозитории, `services/` — бизнес-логику, `observability/` — метрики, логи, трассировку и конфигурацию мониторинга, `load/` — сценарий k6, `db/migrations/` — миграции, `tests/` — unit- и интеграционные тесты.

## Запуск

```
pip install -r requirements.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
python3 -m pgmigrate -d db -t latest migrate
uvicorn main:app --host 0.0.0.0 --port 8000 --log-config observability/uvicorn_log.json
```

Документация: http://127.0.0.1:8000/docs. Для быстрой разработки можно запускать `fastapi dev`, но в этом режиме несколько стартовых строк самого CLI остаются вне JSON, поэтому для демонстрации логов используйте команду с `--log-config`.

## Запрос

```bash
curl -X POST http://127.0.0.1:8000/predict -H 'Content-Type: application/json' -d '{
  "seller_id": 1,
  "is_verified_seller": false,
  "item_id": 10,
  "name": "Ноутбук",
  "description": "Рабочий, без царапин",
  "category": 3,
  "images_qty": 0
}'
```

Все семь полей обязательны, числовые значения от 0. Ответ 200 с `true` или `false`, 400 при неверных данных, 500 при ошибке в сервисе или репозитории.

## Сценарий демонстрации

После миграции и `python3 scripts/seed.py`:

```bash
curl -s -X POST http://127.0.0.1:8000/predict -H 'Content-Type: application/json' \
  -d '{"seller_id": 1, "is_verified_seller": false, "item_id": 10, "name": "Ноутбук", "description": "Рабочий, без царапин", "category": 3, "images_qty": 0}'
curl -s -X POST http://127.0.0.1:8000/simple_predict -H 'Content-Type: application/json' -d '{"item_id": 1}'
curl -s -X POST http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' -H 'X-Request-ID: demo-async-1' -d '{"item_id": 1}'
curl -s http://127.0.0.1:8000/moderation_result/1
curl -s -X POST http://127.0.0.1:8000/close -H 'Content-Type: application/json' -d '{"item_id": 1}'
curl -s http://127.0.0.1:8000/metrics | grep -E 'http_requests_total|model_in_flight|model_rejected_total'
docker compose run --rm k6 run -e RATE=20 -e DURATION=30s -e ITEMS=1000 /scripts/k6.js
```

Повторный `GET /moderation_result/1` после завершения задачи отвечает из Redis; `POST /close` удаляет результат из БД и кэша. При `docker compose stop redis` ручка `/simple_predict` продолжает отвечать 200, а после `docker compose start redis` кэш снова работает без перезапуска API. Метрики видны в Prometheus на http://127.0.0.1:9090, дашборд в Grafana на http://127.0.0.1:3000.

Скринкаст итогового прогона (107 секунд): [docs/video/final-work.mp4](docs/video/final-work.mp4). Показаны конфигурация Prometheus и Grafana с JSON дашборда, таблица результатов нагрузочных прогонов, сработавший алерт, сквозной `trace_id` в логах API, relay и воркера, синхронная и асинхронная ручки в Swagger, получение результата модерации, сообщение в Kafka, кэширование в Redis, метрики API и Grafana.

## База данных

```
docker compose up
python3 -m pgmigrate -d db -t latest migrate
```

Поднимается postgres 16 на порту 5435, база hw. Миграция `db/migrations/V001__init.sql` создает таблицы users и items, связь держится через items.seller_id.

Ручка `POST /simple_predict` принимает только `{"item_id": 1}`, догружает объявление и продавца одним запросом с JOIN и возвращает тот же голый bool. Ответ 200 с `true` или `false`, 400 при неверном идентификаторе, 404 если объявления нет, 500 при ошибке чтения из базы.

```bash
curl -X POST http://127.0.0.1:8000/simple_predict -H 'Content-Type: application/json' -d '{"item_id": 1}'
```

## Асинхронная модерация

Клиент вызывает `POST /async_predict` с `{"item_id": 1}` и сразу получает `{"task_id": N, "status": "pending"}`. Обработчик в одной транзакции создает строку в `moderation_results` и событие в `outbox` с ключом `str(item_id)`, в Kafka не ходит. Если объявления нет, ответ 404. Результат забирается через `GET /moderation_result/{task_id}`: `{"task_id", "status", "is_violation", "error_message"}`. Ручки `/predict` и `/simple_predict` работают как раньше и через BackgroundTasks пишут аудит в `logs/predictions.jsonl`.

Запуск окружения и процессов:

```
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
python3 -m pgmigrate -d db -t latest migrate
uvicorn main:app --host 0.0.0.0 --port 8000 --log-config observability/uvicorn_log.json
python3 -m jobs.outbox_relay
python3 -m jobs.moderation_worker
```

Relay переносит события из `outbox` в топик `moderation.requests` и помечает их `published_at`, воркер группы `moderation-worker` делает предсказание той же логикой и сохраняет результат. Повторная доставка переживается через `processed_events`, временные ошибки повторяются до 3 раз с backoff, необработанные уходят в `moderation.requests.dlq`. Оба процесса завершаются по `SIGTERM` или `SIGINT`: прекращают принимать новые сообщения, дожидаются текущей обработки, закрывают Kafka, соединение с БД и HTTP-сервер метрик. Если PostgreSQL или Kafka недоступны на старте или пропали в работе, relay и воркер пишут ошибку в JSON-лог, ждут `RECONNECT_INTERVAL_S` и повторяют подключение, не падая; после восстановления зависимости продолжают обработку.

### Cron и очистка старых записей

Пример расписания в `jobs/crontab.example`:

```
*/5 * * * * cd /ABSOLUTE/PATH/TO/backend_hse && /usr/bin/python3 -m jobs.moderation_monitor >> logs/cron.log 2>&1
0 * * * * cd /ABSOLUTE/PATH/TO/backend_hse && /usr/bin/python3 -m jobs.cleanup >> logs/cron.log 2>&1
```

`jobs.moderation_monitor` раз в 5 минут пишет метрики очереди, старой задачи и DLQ в JSON-лог и снимает блокировку файлом. `jobs.cleanup` раз в час удаляет только опубликованные строки `outbox` и обработанные `processed_events` старше срока хранения (`CLEANUP_OUTBOX_RETENTION_HOURS` и `CLEANUP_PROCESSED_EVENTS_RETENTION_HOURS`, по умолчанию 24 часа). Два процесса очистки не идут одновременно: взятие `pg_try_advisory_lock` проверяется на отдельном соединении, при занятой блокировке запуск пропускается и завершается с кодом 0. Если БД недоступна, процесс пишет ошибку в лог и выходит с кодом 1.

Про аудит при перезапуске. Запись в `logs/predictions.jsonl` происходит после ответа, поэтому при перезапуске между ответом и записью строка теряется навсегда. Для задач модерации такой подход не годится: потеря означает невыполненную задачу без следа. Поэтому там запись в `outbox` идет в той же транзакции, что и создание задачи, и событие переживает любой перезапуск.

## Кэширование в Redis

`GET /moderation_result/{task_id}` сначала читает кэш `moderation_result:{task_id}`, при промахе идёт в БД и кладёт ответ в кэш с TTL 300 секунд. Запись и удаление через тот же репозиторий: `complete` и `fail` чистят ключ задачи. `POST /close` помечает объявление `is_closed`, удаляет его предсказания из БД и кэша. Закрытое объявление в `simple_predict` и `async_predict` отвечает 404.

Запуск: `docker compose up -d --wait` поднимает redis на порту 6379. По умолчанию модель думает `random.uniform(0.1, 6.0)` секунд, поэтому повторный ответ из кэша виден наглядно.

## Наблюдаемость

`GET /metrics` отдаёт метрики Prometheus в процессе API, воркера и relay:

| Метрика | Тип | Лейблы | Где |
|---|---|---|---|
| `http_requests_total` | counter | `method`, `path`, `status` | middleware API, `path` — шаблон маршрута |
| `http_request_duration_seconds` | histogram | `method`, `path` | middleware API |
| `http_successful_request_duration_seconds` | histogram | `method`, `path` | middleware API, только ответы 2xx для latency SLI |
| `http_in_flight_requests` | gauge | нет | middleware API |
| `model_predictions_total` | counter | `result`=`ok`/`violation`/`timeout`/`error` | `ModerationService.predict` |
| `model_prediction_duration_seconds` | histogram | `result` | `ModerationService.predict` |
| `model_in_flight` | gauge | нет | bulkhead синхронных ручек |
| `model_rejected_total` | counter | нет | bulkhead: запрос не дождался слота за `MODEL_QUEUE_TIMEOUT_S` |
| `cache_requests_total` | counter | `result`=`hit`/`miss`/`error` | `ModerationTaskRepository` и `PredictionRepository` |
| `moderation_messages_total` | counter | `status`=`completed`/`duplicate`/`failed` | воркер |
| `moderation_task_e2e_seconds` | histogram | нет | воркер, от `created_at` задачи до ответа модели |
| `moderation_retries_total` | counter | нет | воркер, каждый повтор временной ошибки |
| `moderation_dlq_total` | counter | нет | воркер, сообщения в DLQ |
| `outbox_unpublished` | gauge | нет | relay |
| `outbox_oldest_unpublished_age_seconds` | gauge | нет | relay |
| `health_degraded` | gauge | `dependency`=`postgres`/`redis` | `/health/ready` |

Метрики, которые есть в задании, называются ровно так: `http_requests_total`, `http_request_duration_seconds`, `http_in_flight_requests`, `model_predictions_total`, `model_prediction_duration_seconds`, `cache_requests_total`, `moderation_messages_total`, `moderation_task_e2e_seconds`, `moderation_retries_total`, `moderation_dlq_total`, `outbox_unpublished`, `outbox_oldest_unpublished_age_seconds`.

Кардинальность: `path` берётся из `scope["route"].path` после `call_next`, поэтому `/moderation_result/1`, `/moderation_result/2` и `/users/1` дают один шаблон, а не уникальные строки; ненайденный маршрут получает `path="unmatched"`. `method`, `status`, `result`, `status` воркера — фиксированные
[... truncated 285 chars ...] перечисления. В лейблах нет идентификаторов задач, пользователей и текстов ошибок, поэтому кардинальность ограничена.

Порты метрик: API `:8000` (`/metrics`), воркер `:8001` (переменная `WORKER_METRICS_PORT`), relay `:8002` (`RELAY_METRICS_PORT`). Prometheus из compose скрейпит все три через `host.docker.internal`.

## Запуск

```
pip install -r requirements.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
python3 -m pgmigrate -d db -t latest migrate
python3 scripts/seed.py
uvicorn main:app --host 0.0.0.0 --port 8000 --log-config observability/uvicorn_log.json
python3 -m jobs.outbox_relay
python3 -m jobs.moderation_worker
```

`--log-config observability/uvicorn_log.json` переводит и собственные логи uvicorn (`Started server process`, ошибки старта) в JSON с полем `trace_id`.

API на `:8000`, Prometheus на `:9090`, Grafana на `:3000` без логина (anonymous Admin), дашборд «Moderation service» провижинится из `observability/grafana/provisioning`. Правило алерта и метрики описаны в `SLO.md`.

Переменные: `MODEL_DELAY_MIN_S=0.1`, `MODEL_DELAY_MAX_S=6.0`, `MODEL_FAILURE_RATE=0` (доля отказов модели), `MODEL_TIMEOUT_S=3`, `MODEL_MAX_CONCURRENCY=10`, `MODEL_QUEUE_TIMEOUT_S=0.1`, `POOL_ACQUIRE_TIMEOUT_S=0.2`, `REDIS_TIMEOUT_S=0.15`.

### Нагрузка через k6

```
docker compose run --rm k6 run -e RATE=20 -e DURATION=30s -e ITEMS=1000 /scripts/k6.js
```

Сценарий — открытая модель (`constant-arrival-rate`) с частотой `RATE` на `DURATION`; каждый запрос выбирает случайный `item_id` из `ITEMS`. Порог `http_req_failed rate<0.001` и `p(99)<1000` совпадает с SLO. Для холодного прогона очистите кэш (`redis-cli FLUSHALL`) и поднимите API с `MODEL_DELAY_MIN_S=0.1`, `MODEL_DELAY_MAX_S=0.3`; для тёплого прогрейте все 1000 объявлений и повторите.

### Результаты

Холодный кэш, один прогон:

| RPS | p50 | p95 | p99 | ошибки | hit ratio |
|---|---|---|---|---|---|
| 20 | 156.7 мс | 286.5 мс | 297.3 мс | 0% | 0.19 |

Тёплый кэш, `MODEL_DELAY_MAX_S=0.3`:

| RATE (target) | фактический RPS | p50 | p95 | p99 | ошибки | hit ratio |
|---|---|---|---|---|---|---|
| 20 | 20 | 2.5 мс | 4.8 мс | 5.0 мс | 0% | 1.0 |
| 100 | 100 | 2.5 мс | 4.8 мс | 5.0 мс | 0% | 1.0 |
| 300 | 300 | 2.5 мс | 4.8 мс | 5.0 мс | 0% | 1.0 |
| 800 | 800 | 2.6 мс | 4.9 мс | 18.7 мс | 0% | 1.0 |
| 1600 | 807 | 1.26 с | 2.64 с | 2.93 с | 33.7% (56.7% в хвосте) | 1.0 |

Сервис держит SLO до 800 RPS включительно (p99 18.7 мс, ошибок нет). На цели 1600 RPS фактическая пропускная способность упирается в 807 RPS: один процесс FastAPI с event loop загружен на 100% CPU (`top` показал 101% у дочернего python3), запросы ждут процессор дольше таймаута модели 3 с, растут 503 и p99 2.93 с. Насыщается CPU одного event loop, а не пул БД: на тёплом кэше запросы в БД не ходят. График с дашборда: `docs/screenshots/dashboard_peak.png`.

Сравнение холодного и тёплого пути на 20 RPS: p50 падает со 156.7 мс до 2.5 мс (в 63 раза), p99 с 297.3 мс до 5.0 мс (в 59 раз), доля попаданий 0.19 → 1.0. Тёплый путь не трогает БД и модель, поэтому держит на два порядка больше RPS.

Отказы и SLO:

* `MODEL_FAILURE_RATE=0.2` и 20 RPS с периодической очисткой кэша: `model_predictions_total{result="error"}` составляет 19% вызовов модели, доля 5xx на `/simple_predict` доходит до 32.7% за 5 минут, алерт `SimplePredictErrorBudgetBurn` переходит в firing, скриншот `docs/screenshots/alert_firing.png`;
* `MODEL_DELAY_MIN_S=5`, `MODEL_DELAY_MAX_S=5` при таймауте 3 с: ответ 503 через 3.011 с, тело `{"detail":"Модель не ответила вовремя..."}`, `model_predictions_total{result="timeout"}` увеличивается;
* остановка Redis: `/simple_predict` отвечает 200 за 254 мс (промах кэша идёт в БД, ошибка Redis логируется и учитывается в `cache_requests_total{result="error"}`), после запуска Redis снова даёт попадания без перезапуска API;
* `GET /health/live` всегда 200; `GET /health/ready` возвращает 503 `not_ready` при недоступной БД (и 200 после восстановления), а при недоступном Redis отвечает 200 `degraded` с `dependencies.redis = "unavailable"`, потому что запросы продолжают идти в PostgreSQL; `health_degraded` показывает 1 для упавшей зависимости.

## Бонус 1. Bulkhead и load shedding

Синхронные ручки `/simple_predict` и `/predict` перед вызовом модели захватывают слот семафора `asyncio.Semaphore(MODEL_MAX_CONCURRENCY)`. Ожидание слота ограничено `MODEL_QUEUE_TIMEOUT_S`: при таймауте ответ сразу `503` с заголовком `Retry-After: 1`, тело просит повторить запрос или использовать `/async_predict`, инкрементится `model_rejected_total`. Пока модель думает, `model_in_flight` растёт и падает после освобождения слота. Попадания в кэш ручку модели не занимают и работают как раньше. Задачи `/async_predict` в bulkhead не входят, их разбирает воркер с ретраями.

Семафор создаётся на event loop (`WeakKeyDictionary`), поэтому `TestClient` и смена размера в тестах не ломают его между циклами.

Тест выше предела модели: `MODEL_DELAY_MIN_S=0.05`, `MODEL_DELAY_MAX_S=0.3`, холодный кэш, `RATE=300`, `DURATION=20s`, `ITEMS=1000` (6001 запрос). При трёх слотах одновременно выполняются не больше трёх вызовов модели, остальные запросы ждут слот и отбрасываются через 0.1 с.

| Режим | Фактический RPS | p50 всех | p95 всех | p99 всех | successful p50 | successful p95 | successful p99 | 5xx / rejected | Успешных |
|---|---|---|---|---|---|---|---|---|---|
| Без ограничения (`MODEL_MAX_CONCURRENCY=10000`) | 300 | 1.56 мс | 241.1 мс | 292.1 мс | 1.56 мс | 241.1 мс | 292.1 мс | 0% | 6001 из 6001 |
| С bulkhead (`MODEL_MAX_CONCURRENCY=3`, очередь 0.1 с) | 300 target, 296 факт | 101.95 мс | 183.5 мс | 352.2 мс | 1.74 мс | 350.7 мс | 387.2 мс | 77.2% | 1369 из 6001 |

C bulkhead: 4632 запроса получили быстрый `503` за ~100 мс (p50 всех равен таймауту очереди), прошли 1369. p99 успешных 387 мс при пороге задержки 1 с, поэтому задержка осталась внутри latency SLO. Отказов за всплеск 4632 из 259 200 допустимых за 30 дней (0.1% от 259.2 млн запросов при 100 RPS), это 1.8% месячного error budget доступности; длительный всплеск такой интенсивности сожжёт бюджет примерно за 18 минут. `model_rejected_total` вырос на 4632. После снятия нагрузки запрос проходит за 2.4 мс. Без ограничения все запросы на 300 RPS успевают за 20 с, но очередь вызовов растёт, а хвост p99 292 мс уже в 10 раз больше тёплого кэша; этот же сервис без ограничения на 1600 RPS падал с p99 2.93 с и 33.7% ошибок.

## Бонус 2. Трассировка через Kafka и логи

`X-Request-ID` на входе читается middleware `TraceIdMiddleware`: если заголовка нет, генерируется uuid4; значение возвращается в ответе. Middleware кладёт id в `ContextVar` на время запроса, loguru и стандартный logging форматируют каждую строку как JSON с полями `ts`, `level`, `service`, `logger`, `trace_id`, `message` и `extra`. Стандартный `uvicorn.access` отключён, потому что middleware логирует запрос сам и уже с `trace_id`.

Трассировка через асинхронный путь: `trace_id` пишется в колонку `outbox.trace_id` (миграция `V004__outbox_trace_id.sql`) и дублируется в JSON payload. Relay публикует Kafka-заголовок `trace_id` байтами UTF-8, воркер восстанавливает id из заголовка сообщения до разбора payload, кладёт в `ContextVar` и обрабатывает событие внутри контекста. Retry-логи, запись результата, DLQ и ошибки парсинга попадают в лог с тем же id; в DLQ `trace_id` возвращается и в payload, и в заголовке. В лейблы метрик `trace_id` не попадает.

Пример прогона: `POST /async_predict` с `X-Request-ID: trace-test-abc123`.

```json
{"ts": "2026-12-22T20:19:21.177687+03:00", "level": "INFO", "service": "api", "logger": "loguru", "trace_id": "trace-test-abc123", "message": "Запрос POST /async_predict"}
{"ts": "2026-12-22T17:19:22.002275+00:00", "level": "INFO", "service": "relay", "logger": "outbox_relay", "trace_id": "trace-test-abc123", "message": "Событие 3ea5eddc43ef4ee89af6f320a1cfa3dc отправлено в moderation.requests"}
{"ts": "2026-12-22T17:19:22.180839+00:00", "level": "INFO", "service": "worker", "logger": "moderation_worker", "trace_id": "trace-test-abc123", "message": "Обработано: task_id=2 (новое=True)"}
```

API отвечает `{"task_id":2,"status":"pending"}` с `x-request-id: trace-test-abc123`, relay отправляет событие, воркер пишет `moderation_results.status=completed`, в `outbox.trace_id` лежит `trace-test-abc123`.

## Тесты

```
pip install -r requirements-dev.txt
pytest -m "not integration"
pytest -m integration
pytest
```

`pytest -m "not integration"` запускает unit-тесты без PostgreSQL и Redis: API, правила и сервис, bulkhead, таймауты, кэш с подменой `PredictionCache`, ретраи, DLQ, метрики, health-логику и формат логов проверяются через TestClient, моки и `MemoryCache`. Kafka producer и consumer в тестах воркера заменены фейками.

`pytest -m integration` требует поднятые PostgreSQL на `localhost:5435/hw` и Redis на `localhost:6379/0` (`docker compose up -d --wait`): фикстура `reseed` очищает таблицы перед каждым тестом и создаёт двух продавцов и три объявления, поэтому повторный запуск не зависит от оставшихся данных. Проверяются миграции и JOIN-выборка, `/simple_predict` и `/async_predict`, кэширование и инвалидация Redis, очистка старых записей, мониторинг очереди и `/health/ready` с реальными зависимостями.

Проверяются оба исхода правила, валидация полей и отказ репозитория с ответом 500.

## Ограничение

Правило наивное, модель появится позже. Точка замены: `ModerationService.predict`.
