import asyncpg

MODERATION_REQUESTS_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"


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
            cached = await self._cache.get(task_id)
            if cached is not None:
                return cached
        row = await self._conn.fetchrow(
            "SELECT id AS task_id, status, is_violation, error_message"
            " FROM moderation_results WHERE id = $1",
            task_id,
        )
        if row is None:
            return None
        data = dict(row)
        if self._cache is not None:
            await self._cache.set(task_id, data)
        return data

    async def complete(self, task_id: int, is_violation: bool) -> None:
        await self._conn.execute(
            "UPDATE moderation_results SET status = 'completed', is_violation = $2,"
            " processed_at = now() WHERE id = $1",
            task_id,
            is_violation,
        )
        if self._cache is not None:
            await self._cache.delete(task_id)

    async def fail(self, task_id: int, error_message: str) -> None:
        await self._conn.execute(
            "UPDATE moderation_results SET status = 'failed', error_message = $2,"
            " processed_at = now() WHERE id = $1",
            task_id,
            error_message,
        )
        if self._cache is not None:
            await self._cache.delete(task_id)

    async def delete_for_item(self, item_id: int) -> list[int]:
        rows = await self._conn.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
        )
        task_ids = [int(row["id"]) for row in rows]
        if self._cache is not None:
            await self._cache.delete_many(task_ids)
        return task_ids
