"""Периодическая очистка старых записей outbox и processed_events.

Удаляет только опубликованные события outbox и обработанные события старше
срока хранения. Два процесса не работают одновременно благодаря advisory
lock PostgreSQL. Если блокировка занята, процесс выходит с кодом 0.

Запуск из корня проекта: python -m jobs.cleanup
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TypedDict

import asyncpg

from config import (
    cleanup_outbox_retention_hours,
    cleanup_processed_events_retention_hours,
)
from observability.logging import configure_service_logging
from repositories.database import dsn

ADVISORY_LOCK_KEY = 0x636C65616E7570  # ASCII-код слова cleanup

logger = logging.getLogger("cleanup")

Connect = Callable[[str], Awaitable[asyncpg.Connection]]


class CleanupResult(TypedDict):
    skipped: bool
    outbox_deleted: int
    processed_events_deleted: int


async def try_acquire_lock(conn: asyncpg.Connection, lock_key: int = ADVISORY_LOCK_KEY) -> bool:
    """Пытается взять сессионную advisory lock без ожидания."""
    acquired = await conn.fetchval("SELECT pg_try_advisory_lock($1)", lock_key)
    return bool(acquired)


async def release_lock(conn: asyncpg.Connection, lock_key: int = ADVISORY_LOCK_KEY) -> None:
    """Освобождает сессионную advisory lock на том же соединении."""
    await conn.fetchval("SELECT pg_advisory_unlock($1)", lock_key)


async def cleanup(conn: asyncpg.Connection, lock_key: int = ADVISORY_LOCK_KEY) -> CleanupResult:
    """Чистит старые строки под advisory lock и возвращает счетчики удаления.

    Шаг 1: берет блокировку, при занятой блокировке возвращает skipped.
    Шаг 2: удаляет опубликованный outbox старше срока хранения.
    Шаг 3: удаляет processed_events старше срока хранения и снимает блокировку.
    """
    if not await try_acquire_lock(conn, lock_key):
        result: CleanupResult = {
            "skipped": True,
            "outbox_deleted": 0,
            "processed_events_deleted": 0,
        }
        logger.info("Очистка пропущена: блокировка занята", extra=dict(result))
        return result
    try:
        outbox_deleted = await conn.fetchval(
            "WITH deleted AS ("
            " DELETE FROM outbox"
            " WHERE published_at IS NOT NULL"
            " AND published_at < now() - make_interval(secs => $1)"
            " RETURNING 1"
            ") SELECT count(*) FROM deleted",
            cleanup_outbox_retention_hours() * 3600.0,
        )
        processed_deleted = await conn.fetchval(
            "WITH deleted AS ("
            " DELETE FROM processed_events"
            " WHERE processed_at < now() - make_interval(secs => $1)"
            " RETURNING 1"
            ") SELECT count(*) FROM deleted",
            cleanup_processed_events_retention_hours() * 3600.0,
        )
        result = {
            "skipped": False,
            "outbox_deleted": int(outbox_deleted),
            "processed_events_deleted": int(processed_deleted),
        }
        logger.info("Очистка завершена", extra=dict(result))
        return result
    finally:
        await release_lock(conn, lock_key)


async def amain(connect: Connect | None = None) -> CleanupResult:
    """Открывает соединение, запускает очистку и закрывает соединение."""
    connector = connect or asyncpg.connect
    conn = await connector(dsn())
    try:
        return await cleanup(conn)
    finally:
        await conn.close()


def main() -> None:
    """Точка входа CLI: ошибки БД логирует и завершает процесс с кодом 1."""
    try:
        asyncio.run(amain())
    except Exception:
        logger.exception("Очистка не выполнена")
        raise SystemExit(1)


if __name__ == "__main__":
    configure_service_logging("cleanup")
    main()
