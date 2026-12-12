# Сервис проверки объявлений

FastAPI-сервис. `POST /predict` принимает данные объявления и возвращает `true` при нарушении, `false` без нарушения.

Правило первого этапа: подтверждённый продавец нарушений не имеет, неподтверждённый получает `true` при `images_qty = 0`.

| is_verified_seller | images_qty | Ответ |
| --- | --- | --- |
| true | любое | false |
| false | 0 | true |
| false | 1 и больше | false |

Логика по слоям: обработчик в `routers/predict.py`, схема в `schemas/predict.py`, сервис в `services/moderation.py`, порог в `repositories/rules.py`.

## Запуск

```
pip install -r requirements.txt
fastapi dev
```

Документация: http://127.0.0.1:8000/docs.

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
fastapi dev
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Relay переносит события из `outbox` в топик `moderation.requests` и помечает их `published_at`, воркер группы `moderation-worker` делает предсказание той же логикой и сохраняет результат. Повторная доставка переживается через `processed_events`, временные ошибки повторяются до 3 раз с backoff, необработанные уходят в `moderation.requests.dlq`. Мониторинг: `python -m jobs.moderation_monitor`, расписание в `jobs/crontab.example`.

Про аудит при перезапуске. Запись в `logs/predictions.jsonl` происходит после ответа, поэтому при перезапуске между ответом и записью строка теряется навсегда. Для задач модерации такой подход не годится: потеря означает невыполненную задачу без следа. Поэтому там запись в `outbox` идет в той же транзакции, что и создание задачи, и событие переживает любой перезапуск.

## Кэширование в Redis

`GET /moderation_result/{task_id}` сначала читает кэш `moderation_result:{task_id}`, при промахе идёт в БД и кладёт ответ в кэш с TTL 300 секунд. Запись и удаление через тот же репозиторий: `complete` и `fail` чистят ключ задачи. `POST /close` помечает объявление `is_closed`, удаляет его предсказания из БД и кэша. Закрытое объявление в `simple_predict` и `async_predict` отвечает 404.

Запуск: `docker compose up -d --wait` поднимает redis на порту 6379. Предсказание спит `random.uniform(0.1, 6.0)` секунд, поэтому повторный ответ из кэша виден наглядно.

## Тесты

```
pip install -r requirements-dev.txt
pytest
```

Проверяются оба исхода правила, валидация полей и отказ репозитория с ответом 500.

## Ограничение

Правило наивное, модель появится позже. Точка замены: `ModerationService.predict`.
