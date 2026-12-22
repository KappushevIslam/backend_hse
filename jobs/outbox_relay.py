"""Relay переносит события из outbox в Kafka.

Запуск из корня проекта: python -m jobs.outbox_relay
"""

import asyncio
import json
import logging
import signal

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server

import asyncpg
from asyncpg.exceptions import InterfaceError, PostgresError

from clients.kafka import create_producer
from config import relay_metrics_port
from observability.logging import configure_service_logging
from observability.metrics import (
    OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS,
    OUTBOX_UNPUBLISHED,
)
from observability.trace import trace_context
from repositories.database import dsn
from repositories.outbox import OutboxRepository

BATCH_SIZE = 100
POLL_INTERVAL_S = 1.0
RECONNECT_INTERVAL_S = 5.0
RECOVERABLE_ERRORS = (KafkaError, OSError, TimeoutError, PostgresError, InterfaceError)

logger = logging.getLogger("outbox_relay")


async def publish_batch(producer: AIOKafkaProducer, limit: int = BATCH_SIZE) -> int:
    """Публикует до limit неотправленных событий, помечает их и возвращает их число."""
    conn = await asyncpg.connect(dsn())
    try:
        async with conn.transaction():
            rows = await OutboxRepository(conn).select_unpublished(limit)
            for row in rows:
                trace_id = row.get("trace_id") or row["payload"].get("trace_id") or None
                with trace_context(trace_id):
                    headers = []
                    if trace_id:
                        headers.append(("trace_id", trace_id.encode("utf-8")))
                    await producer.send_and_wait(
                        row["topic"],
                        key=row["key"].encode("utf-8"),
                        value=json.dumps(row["payload"], ensure_ascii=False).encode("utf-8"),
                        headers=headers,
                    )
                    logger.info("Событие %s отправлено в %s", row["event_id"], row["topic"])
            if rows:
                await OutboxRepository(conn).mark_published([row["id"] for row in rows])
            return len(rows)
    finally:
        await conn.close()


async def refresh_outbox_metrics() -> None:
    conn = await asyncpg.connect(dsn())
    try:
        row = await conn.fetchrow(
            "SELECT count(*) AS total,"
            " extract(epoch FROM now() - min(created_at)) AS age"
            " FROM outbox WHERE published_at IS NULL"
        )
    finally:
        await conn.close()
    total = int(row["total"]) if row is not None else 0
    age = float(row["age"]) if row is not None and row["age"] is not None else 0.0
    OUTBOX_UNPUBLISHED.set(total)
    OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS.set(max(age, 0.0))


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


async def run_relay(stop_event: asyncio.Event | None = None) -> None:
    stop = stop_event or asyncio.Event()
    try:
        while not stop.is_set():
            try:
                producer = create_producer()
                await producer.start()
                try:
                    logger.info("Relay запущен")
                    while not stop.is_set():
                        await refresh_outbox_metrics()
                        if stop.is_set():
                            break
                        published = await publish_batch(producer)
                        if published == 0 and not stop.is_set():
                            await _wait_or_stop(stop, POLL_INTERVAL_S)
                finally:
                    await producer.stop()
            except RECOVERABLE_ERRORS as exc:
                if stop.is_set():
                    break
                # Kafka или БД недоступна: пишем в лог и пробуем снова, процесс жив.
                logger.warning(
                    "Relay ждет (%s), повтор через %s с", exc, RECONNECT_INTERVAL_S
                )
                await _wait_or_stop(stop, RECONNECT_INTERVAL_S)
    finally:
        if stop.is_set():
            logger.info("Relay останавливается")
            logger.info("Relay остановлен")


async def main() -> None:
    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)
    await run_relay(stop_event)


if __name__ == "__main__":
    configure_service_logging("relay")
    start_http_server(relay_metrics_port())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
