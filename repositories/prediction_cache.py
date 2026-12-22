import json
import os

from redis.asyncio import Redis

from config import redis_timeout_s

CACHE_TTL_S = 300
# TTL 300 секунд: завершённое предсказание не меняется, кэш только разгружает чтения.
# Свежесть держат явные инвалидации при complete, fail и close, долгий TTL безопасен.


def _key(task_id: int) -> str:
    return f"moderation_result:{task_id}"


def _prediction_key(item_id: int) -> str:
    return f"prediction:{item_id}"


class PredictionCache:
    """Сторадж сохранённых результатов предсказаний в Redis."""

    def __init__(self, client=None, url: str | None = None) -> None:
        timeout = redis_timeout_s()
        self._client = client or Redis.from_url(
            url or os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            decode_responses=True,
            socket_connect_timeout=timeout,
            socket_timeout=timeout,
        )

    async def get(self, task_id: int) -> dict | None:
        raw = await self._client.get(_key(task_id))
        return json.loads(raw) if raw is not None else None

    async def set(self, task_id: int, data: dict, ttl: int = CACHE_TTL_S) -> None:
        await self._client.set(_key(task_id), json.dumps(data, ensure_ascii=False), ex=ttl)

    async def delete(self, task_id: int) -> None:
        await self._client.delete(_key(task_id))

    async def delete_many(self, task_ids: list[int]) -> None:
        if task_ids:
            await self._client.delete(*[_key(task_id) for task_id in task_ids])

    async def clear(self) -> None:
        await self._client.flushdb()

    async def ping(self) -> None:
        await self._client.ping()

    async def get_prediction(self, item_id: int) -> bool | None:
        raw = await self._client.get(_prediction_key(item_id))
        return None if raw is None else bool(json.loads(raw))

    async def set_prediction(
        self, item_id: int, is_violation: bool, ttl: int = CACHE_TTL_S
    ) -> None:
        await self._client.set(
            _prediction_key(item_id), json.dumps(is_violation), ex=ttl
        )

    async def delete_prediction(self, item_id: int) -> None:
        await self._client.delete(_prediction_key(item_id))
