"""Воркер модерации: читает moderation.requests, предсказывает, пишет результат в БД.

Гарантии: at-least-once (коммит offset после обработки), идемпотентность через
processed_events, ретраи временных ошибок с backoff, DLQ для необработанных.

Запуск из корня проекта: python -m jobs.moderation_worker
"""

import asyncio
import inspect
import json
import logging
import random
import signal
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from asyncpg.exceptions import InterfaceError, PostgresError
from prometheus_client import start_http_server

from clients.kafka import create_consumer, create_producer
from config import worker_metrics_port
from exceptions import ModelError, ModelTimeoutError
from observability.logging import configure_service_logging
from observability.metrics import (
    MODERATION_DLQ_TOTAL,
    MODERATION_MESSAGES_TOTAL,
    MODERATION_RETRIES_TOTAL,
    MODERATION_TASK_E2E_SECONDS,
)
from observability.trace import get_trace_id, trace_context
from repositories.database import acquire_timeout, close_pool, get_pool
from repositories.items import ItemRepository
from repositories.moderation_tasks import (
    MODERATION_DLQ_TOPIC,
    MODERATION_REQUESTS_TOPIC,
    ModerationTaskRepository,
)
from repositories.prediction_cache import PredictionCache
from schemas.predict import PredictRequest
from services.moderation import ModerationService

GROUP_ID = "moderation-worker"
MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_MAX_S = 10.0
BACKOFF_JITTER_S = 1.0
RECONNECT_INTERVAL_S = 5.0
POLL_TIMEOUT_MS = 500

logger = logging.getLogger("moderation_worker")

PredictFn = Callable[[dict[str, Any]], bool | Awaitable[bool]]
SleepFn = Callable[[float], Awaitable[None]]
RECOVERABLE_ERRORS = (KafkaError, OSError, TimeoutError, PostgresError, InterfaceError)

_result_cache: PredictionCache | None = None


def _task_repository(conn) -> ModerationTaskRepository:
    global _result_cache
    if _result_cache is None:
        _result_cache = PredictionCache()
    try:
        return ModerationTaskRepository(conn, _result_cache)
    except TypeError:
        return ModerationTaskRepository(conn)


class TemporaryModerationError(Exception):
    """Временная ошибка: БД недоступна, таймаут модели. Повтор имеет смысл."""


class PermanentModerationError(Exception):
    """Постоянная ошибка: объявление удалили, сообщение невалидно. Повтор бесполезен."""


def _trace_id_from_headers(msg) -> str | None:
    for key, value in getattr(msg, "headers", None) or ():
        key_text = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else key
        if key_text == "trace_id" and value:
            return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else str(value)
    return None


def _send_headers(error_trace_id: str | None) -> list[tuple[str, bytes]] | list:
    return [("trace_id", error_trace_id.encode("utf-8"))] if error_trace_id else []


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


async def default_predict(data: dict[str, Any]) -> bool:
    try:
        return await ModerationService().predict(PredictRequest(**data))
    except ModelTimeoutError as exc:
        raise TemporaryModerationError("Таймаут модели") from exc
    except ModelError as exc:
        raise TemporaryModerationError(f"Ошибка модели: {exc}") from exc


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
            MODERATION_MESSAGES_TOTAL.labels("duplicate").inc()
            return False
        try:
            data = await ItemRepository(conn).get_for_prediction(event["item_id"])
        except (OSError, asyncio.TimeoutError) as exc:
            raise TemporaryModerationError(f"БД недоступна: {exc}") from exc
        if data is None:
            raise PermanentModerationError("Объявление удалено")
        predict = predict_fn or default_predict
        try:
            result = predict(data)
            if inspect.isawaitable(result):
                result = await result
        except (TemporaryModerationError, PermanentModerationError):
            raise
        except Exception as exc:
            raise PermanentModerationError(f"Предсказание упало: {exc}") from exc
        await _task_repository(conn).complete(event["task_id"], result)
        created_at = await conn.fetchval(
            "SELECT created_at FROM moderation_results WHERE id = $1", event["task_id"]
        )
    if created_at is not None:
        age = (datetime.now(timezone.utc) - created_at).total_seconds()
        MODERATION_TASK_E2E_SECONDS.observe(max(age, 0.0))
    MODERATION_MESSAGES_TOTAL.labels("completed").inc()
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
        except TemporaryModerationError as exc:
            if attempt + 1 >= MAX_ATTEMPTS:
                raise
            MODERATION_RETRIES_TOTAL.inc()
            delay = backoff_delay(attempt)
            logger.warning(
                "Временная ошибка (попытка %s/%s): %s; повтор через %.2f с",
                attempt + 1,
                MAX_ATTEMPTS,
                exc,
                delay,
            )
            await sleep(delay)
            attempt += 1


async def send_to_dlq(
    producer: AIOKafkaProducer,
    msg,
    error: Exception,
    attempts: int,
    trace_id: str | None = None,
) -> None:
    """Отправляет необработанное сообщение в DLQ с тем же ключом."""
    trace_id = trace_id or get_trace_id() or None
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
        "trace_id": trace_id,
    }
    await producer.send_and_wait(
        MODERATION_DLQ_TOPIC,
        key=msg.key,
        value=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers=_send_headers(trace_id),
    )
    MODERATION_DLQ_TOTAL.inc()


async def process_message(
    conn,
    dlq_producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    msg,
    predict_fn: PredictFn | None = None,
    sleep: SleepFn = asyncio.sleep,
) -> None:
    """Обрабатывает одно сообщение и коммитит offset после обработки или DLQ."""
    header_trace_id = _trace_id_from_headers(msg)
    try:
        event = parse_event(msg.value)
    except PermanentModerationError as exc:
        with trace_context(header_trace_id):
            await send_to_dlq(dlq_producer, msg, exc, 0, header_trace_id)
            MODERATION_MESSAGES_TOTAL.labels("failed").inc()
            logger.error("Невалидное сообщение отправлено в DLQ: %s", exc)
            await consumer.commit()
        return
    trace_id = header_trace_id or event.get("trace_id") or None
    with trace_context(trace_id):
        try:
            processed, _ = await handle_with_retry(conn, event, predict_fn, sleep)
        except PermanentModerationError as exc:
            await send_to_dlq(dlq_producer, msg, exc, 1, trace_id)
            await _task_repository(conn).fail(
                event["task_id"], f"{type(exc).__name__}: {exc}"
            )
            MODERATION_MESSAGES_TOTAL.labels("failed").inc()
            logger.error("Задача %s не обработана: %s", event["task_id"], exc)
            await consumer.commit()
            return
        except TemporaryModerationError as exc:
            await send_to_dlq(dlq_producer, msg, exc, MAX_ATTEMPTS, trace_id)
            await _task_repository(conn).fail(
                event["task_id"], f"{type(exc).__name__}: {exc}"
            )
            MODERATION_MESSAGES_TOTAL.labels("failed").inc()
            logger.error("Задача %s не обработана после ретраев: %s", event["task_id"], exc)
            await consumer.commit()
            return
        logger.info("Обработано: task_id=%s (новое=%s)", event["task_id"], processed)
        await consumer.commit()


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop, stop_event: asyncio.Event
) -> None:
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)


async def _wait_or_stop(stop: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=timeout)
    except TimeoutError:
        pass


async def _next_message(consumer: AIOKafkaConsumer) -> Any | None:
    getmany = getattr(consumer, "getmany", None)
    if getmany is not None:
        batches = await getmany(timeout_ms=POLL_TIMEOUT_MS, max_records=1)
        if isinstance(batches, dict):
            for records in batches.values():
                if records:
                    return records[0]
            return None
        if batches:
            return batches[0] if isinstance(batches, (list, tuple)) else batches
        return None
    try:
        return await asyncio.wait_for(consumer.getone(), timeout=POLL_TIMEOUT_MS / 1000)
    except TimeoutError:
        return None


async def run_worker(stop_event: asyncio.Event | None = None) -> None:
    stop = stop_event or asyncio.Event()
    pool = None
    try:
        while not stop.is_set():
            if pool is None:
                try:
                    pool = await get_pool()
                except RECOVERABLE_ERRORS as exc:
                    logger.warning(
                        "Воркер ждет БД (%s), повтор через %s с", exc, RECONNECT_INTERVAL_S
                    )
                    await _wait_or_stop(stop, RECONNECT_INTERVAL_S)
                    continue
            producer = None
            consumer = None
            try:
                producer = create_producer()
                await producer.start()
                consumer = create_consumer(MODERATION_REQUESTS_TOPIC, GROUP_ID)
                await consumer.start()
                logger.info("Воркер запущен")
                while not stop.is_set():
                    msg = await _next_message(consumer)
                    if msg is None:
                        continue
                    async with pool.acquire(timeout=acquire_timeout()) as conn:
                        await process_message(conn, producer, consumer, msg)
            except RECOVERABLE_ERRORS as exc:
                if stop.is_set():
                    break
                logger.warning(
                    "Воркер ждет (%s), повтор через %s с", exc, RECONNECT_INTERVAL_S
                )
                await _wait_or_stop(stop, RECONNECT_INTERVAL_S)
            finally:
                if consumer is not None:
                    await consumer.stop()
                if producer is not None:
                    await producer.stop()
    finally:
        if stop.is_set():
            logger.info("Воркер останавливается")
        await close_pool()
        if stop.is_set():
            logger.info("Воркер остановлен")


async def main() -> None:
    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)
    await run_worker(stop_event)


if __name__ == "__main__":
    configure_service_logging("worker")
    start_http_server(worker_metrics_port())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
