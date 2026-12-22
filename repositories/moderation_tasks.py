import asyncpg
from loguru import logger

from observability.metrics import CACHE_REQUESTS_TOTAL
from repositories.prediction_cache import CACHE_TTL_S

MODERATION_REQUESTS_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"


def _cache_error(exc: Exception, operation: str, task_id: int) -> None:
    CACHE_REQUESTS_TOTAL.labels("error").inc()
    logger.warning("Кэш Redis недоступен ({} task_id={}): {}", operation, task_id, exc)


class ModerationTaskRepository:
    """Строки таблицы moderation_results. Чтение идёт через кэш, запись его чистит."""

    def __init__(self, conn: asyncpg.Connection, cache=None) -> None:
        self._conn = conn
        self._cache = cache

    async def create_pending(self, item_id: int) -> int:
        row = await self._conn.fetchrow(
            "INSERT INTO moderation_results (item_id, status)"
            " VALUES ($1, 'pending') RETURNING id",
            item_id,
        )
        assert row is not None
        return int(row["id"])

    async def get_by_id(self, task_id: int) -> dict | None:
        if self._cache is not None:
            try:
                cached = await self._cache.get(task_id)
            except Exception as exc:
                _cache_error(exc, "get", task_id)
            else:
                if cached is not None:
                    CACHE_REQUESTS_TOTAL.labels("hit").inc()
                    return cached
                CACHE_REQUESTS_TOTAL.labels("miss").inc()
        row = await self._conn.fetchrow(
            "SELECT id AS task_id, status, is_violation, error_message"
            " FROM moderation_results WHERE id = $1",
            task_id,
        )
        if row is None:
            return None
        data = dict(row)
        if self._cache is not None and data["status"] != "pending":
            try:
                await self._cache.set(task_id, data, CACHE_TTL_S)
            except Exception as exc:
                _cache_error(exc, "set", task_id)
        return data

    async def complete(self, task_id: int, is_violation: bool) -> None:
        await self._conn.execute(
            "UPDATE moderation_results SET status = 'completed', is_violation = $2,"
            " processed_at = now() WHERE id = $1",
            task_id,
            is_violation,
        )
        if self._cache is not None:
            try:
                await self._cache.delete(task_id)
            except Exception as exc:
                _cache_error(exc, "delete", task_id)

    async def fail(self, task_id: int, error_message: str) -> None:
        await self._conn.execute(
            "UPDATE moderation_results SET status = 'failed', error_message = $2,"
            " processed_at = now() WHERE id = $1",
            task_id,
            error_message,
        )
        if self._cache is not None:
            try:
                await self._cache.delete(task_id)
            except Exception as exc:
                _cache_error(exc, "delete", task_id)

    async def delete_for_item(self, item_id: int) -> list[int]:
        rows = await self._conn.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
        )
        task_ids = [int(row["id"]) for row in rows]
        if self._cache is not None:
            try:
                await self._cache.delete_many(task_ids)
            except Exception as exc:
                _cache_error(exc, "delete_many", item_id)
        return task_ids
