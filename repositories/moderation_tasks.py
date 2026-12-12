import asyncpg

MODERATION_REQUESTS_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"


class ModerationTaskRepository:
    """Строки таблицы moderation_results."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def create_pending(self, item_id: int) -> int:
        row = await self._conn.fetchrow(
            "INSERT INTO moderation_results (item_id, status)"
            " VALUES ($1, 'pending') RETURNING id",
            item_id,
        )
        assert row is not None
        return int(row["id"])

    async def get_by_id(self, task_id: int) -> dict | None:
        row = await self._conn.fetchrow(
            "SELECT id AS task_id, status, is_violation, error_message"
            " FROM moderation_results WHERE id = $1",
            task_id,
        )
        return dict(row) if row is not None else None

    async def complete(self, task_id: int, is_violation: bool) -> None:
        await self._conn.execute(
            "UPDATE moderation_results SET status = 'completed', is_violation = $2,"
            " processed_at = now() WHERE id = $1",
            task_id,
            is_violation,
        )

    async def fail(self, task_id: int, error_message: str) -> None:
        await self._conn.execute(
            "UPDATE moderation_results SET status = 'failed', error_message = $2,"
            " processed_at = now() WHERE id = $1",
            task_id,
            error_message,
        )
