import json
from typing import Any

import asyncpg

from observability.trace import get_trace_id


class OutboxRepository:
    """Строки таблицы outbox. Запись идет в той же транзакции, что и данные."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def insert(
        self,
        topic: str,
        key: str,
        payload: dict[str, Any],
        event_id: str,
        trace_id: str | None = None,
    ) -> None:
        if trace_id is None:
            trace_id = get_trace_id() or ""
        await self._conn.execute(
            "INSERT INTO outbox (event_id, topic, key, payload, trace_id)"
            " VALUES ($1, $2, $3, $4::jsonb, $5)",
            event_id,
            topic,
            key,
            json.dumps(payload, ensure_ascii=False),
            trace_id,
        )

    async def select_unpublished(self, limit: int) -> list[dict[str, Any]]:
        # SKIP LOCKED: несколько relay не забирают одни и те же строки.
        # Вызывать внутри транзакции, иначе блокировка снимется сразу.
        rows = await self._conn.fetch(
            "SELECT id, event_id, topic, key, payload, trace_id FROM outbox"
            " WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED",
            limit,
        )
        return [{**dict(row), "payload": json.loads(row["payload"])} for row in rows]

    async def mark_published(self, ids: list[int]) -> None:
        await self._conn.execute(
            "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
            ids,
        )
