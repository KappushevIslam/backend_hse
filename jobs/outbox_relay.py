"""Relay переносит события из outbox в Kafka.

Запуск из корня проекта: python -m jobs.outbox_relay
"""

import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

import asyncpg

from repositories.database import dsn
from repositories.outbox import OutboxRepository

BATCH_SIZE = 100
POLL_INTERVAL_S = 1.0
RECONNECT_INTERVAL_S = 5.0
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

logger = logging.getLogger("outbox_relay")


async def publish_batch(producer: AIOKafkaProducer, limit: int = BATCH_SIZE) -> int:
    """Публикует до limit неотправленных событий, помечает их и возвращает их число."""
    conn = await asyncpg.connect(dsn())
    try:
        async with conn.transaction():
            rows = await OutboxRepository(conn).select_unpublished(limit)
            for row in rows:
                await producer.send_and_wait(
                    row["topic"],
                    key=row["key"].encode("utf-8"),
                    value=json.dumps(row["payload"], ensure_ascii=False).encode("utf-8"),
                )
            if rows:
                await OutboxRepository(conn).mark_published([row["id"] for row in rows])
            return len(rows)
    finally:
        await conn.close()


async def main() -> None:
    while True:
        try:
            producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
            await producer.start()
            try:
                logger.info("Relay запущен")
                while True:
                    published = await publish_batch(producer)
                    if published == 0:
                        await asyncio.sleep(POLL_INTERVAL_S)
            finally:
                await producer.stop()
        except (KafkaError, OSError) as exc:
            # Kafka или БД недоступна: пишем в лог и пробуем снова, процесс жив.
            logger.warning("Relay ждет (%s), повтор через %s с", exc, RECONNECT_INTERVAL_S)
            await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
