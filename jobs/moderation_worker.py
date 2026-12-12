"""Воркер модерации: читает moderation.requests, предсказывает, пишет результат в БД.

Гарантии: at-least-once (коммит offset после обработки), идемпотентность через
processed_events, ретраи временных ошибок с backoff, DLQ для необработанных.

Запуск из корня проекта: python -m jobs.moderation_worker
"""

import asyncio
import json
import logging
import os
import random
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from repositories.database import get_pool
from repositories.items import ItemRepository
from repositories.moderation_tasks import (
    MODERATION_DLQ_TOPIC,
    MODERATION_REQUESTS_TOPIC,
    ModerationTaskRepository,
)
from schemas.predict import PredictRequest
from services.moderation import ModerationService

GROUP_ID = "moderation-worker"
MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_MAX_S = 10.0
BACKOFF_JITTER_S = 1.0
RECONNECT_INTERVAL_S = 5.0
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

logger = logging.getLogger("moderation_worker")

PredictFn = Callable[[dict[str, Any]], bool]
SleepFn = Callable[[float], Awaitable[None]]


class TemporaryModerationError(Exception):
    """Временная ошибка: БД недоступна, таймаут модели. Повтор имеет смысл."""


class PermanentModerationError(Exception):
    """Постоянная ошибка: объявление удалили, сообщение невалидно. Повтор бесполезен."""


def backoff_delay(attempt: int) -> float:
    """Пауза перед повтором: min(base * 2 ** attempt, max) плюс jitter от 0."""
    return min(BACKOFF_BASE_S * 2**attempt, BACKOFF_MAX_S) + random.uniform(
        0, BACKOFF_JITTER_S
    )


def parse_event(raw: bytes) -> dict[str, Any]:
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PermanentModerationError(f"Невалидное сообщение: {exc}") from exc
    if not isinstance(data, dict) or not {"event_id", "task_id", "item_id"} <= set(data):
        raise PermanentModerationError("Невалидное сообщение: нет event_id, task_id, item_id")
    return data


def default_predict(data: dict[str, Any]) -> bool:
    return ModerationService().predict(PredictRequest(**data))


async def handle_event(
    conn, event: dict[str, Any], predict_fn: PredictFn | None = None
) -> bool:
    """Делает предсказание и сохраняет результат. Возвращает False для дубля.

    Сначала занимает event_id в той же транзакции. Дубль выходит до предсказания,
    временная ошибка откатывает занятие и повтор начинается с чистого листа.
    """
    async with conn.transaction():
        row = await conn.fetchrow(
            "INSERT INTO processed_events (event_id) VALUES ($1)"
            " ON CONFLICT DO NOTHING RETURNING event_id",
            event["event_id"],
        )
        if row is None:
            logger.info("Дубль %s пропущен", event["event_id"])
            return False
        try:
            data = await ItemRepository(conn).get_for_prediction(event["item_id"])
        except (OSError, asyncio.TimeoutError) as exc:
            raise TemporaryModerationError(f"БД недоступна: {exc}") from exc
        if data is None:
            raise PermanentModerationError("Объявление удалено")
        predict = predict_fn or default_predict
        try:
            is_violation = predict(data)
        except (TemporaryModerationError, PermanentModerationError):
            raise
        except Exception as exc:
            raise PermanentModerationError(f"Предсказание упало: {exc}") from exc
        await ModerationTaskRepository(conn).complete(event["task_id"], is_violation)
    return True


async def handle_with_retry(
    conn,
    event: dict[str, Any],
    predict_fn: PredictFn | None = None,
    sleep: SleepFn = asyncio.sleep,
) -> tuple[bool, int]:
    """Повторяет handle_event до MAX_ATTEMPTS раз, но только для временных ошибок."""
    attempt = 0
    while True:
        try:
            return await handle_event(conn, event, predict_fn), attempt + 1
        except TemporaryModerationError:
            if attempt + 1 >= MAX_ATTEMPTS:
                raise
            await sleep(backoff_delay(attempt))
            attempt += 1


async def send_to_dlq(producer: AIOKafkaProducer, msg, error: Exception, attempts: int) -> None:
    """Отправляет необработанное сообщение в DLQ с тем же ключом."""
    try:
        original = json.loads(msg.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        original = msg.value.decode("utf-8", errors="replace")
    body = {
        "original": original,
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset},
    }
    await producer.send_and_wait(
        MODERATION_DLQ_TOPIC,
        key=msg.key,
        value=json.dumps(body, ensure_ascii=False).encode("utf-8"),
    )


async def process_message(
    conn,
    dlq_producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    msg,
    predict_fn: PredictFn | None = None,
    sleep: SleepFn = asyncio.sleep,
) -> None:
    """Обрабатывает одно сообщение и коммитит offset после обработки или DLQ."""
    try:
        event = parse_event(msg.value)
    except PermanentModerationError as exc:
        await send_to_dlq(dlq_producer, msg, exc, 0)
        await consumer.commit()
        return
    try:
        processed, _ = await handle_with_retry(conn, event, predict_fn, sleep)
    except PermanentModerationError as exc:
        await send_to_dlq(dlq_producer, msg, exc, 1)
        await ModerationTaskRepository(conn).fail(
            event["task_id"], f"{type(exc).__name__}: {exc}"
        )
        await consumer.commit()
        return
    except TemporaryModerationError as exc:
        await send_to_dlq(dlq_producer, msg, exc, MAX_ATTEMPTS)
        await ModerationTaskRepository(conn).fail(
            event["task_id"], f"{type(exc).__name__}: {exc}"
        )
        await consumer.commit()
        return
    logger.info("Обработано: task_id=%s (новое=%s)", event["task_id"], processed)
    await consumer.commit()


async def main() -> None:
    pool = await get_pool()
    while True:
        try:
            producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
            await producer.start()
            consumer = AIOKafkaConsumer(
                MODERATION_REQUESTS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=GROUP_ID,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            await consumer.start()
            try:
                logger.info("Воркер запущен")
                async with pool.acquire() as conn:
                    async for msg in consumer:
                        await process_message(conn, producer, consumer, msg)
            finally:
                await consumer.stop()
                await producer.stop()
        except (KafkaError, OSError) as exc:
            logger.warning("Воркер ждет (%s), повтор через %s с", exc, RECONNECT_INTERVAL_S)
            await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
