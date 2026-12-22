import asyncpg
import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError

import routers.predict as predict_api
from helpers import DSN, run, sample, reseed
from main import app
from repositories.moderation_tasks import ModerationTaskRepository


class BrokenCache:
    async def get(self, task_id: int) -> None:
        raise ConnectionError("redis down")

    async def set(self, task_id: int, data: dict, ttl: int = 0) -> None:
        raise ConnectionError("redis down")

    async def delete(self, task_id: int) -> None:
        raise ConnectionError("redis down")

    async def delete_many(self, task_ids: list[int]) -> None:
        raise ConnectionError("redis down")

    async def get_prediction(self, item_id: int) -> None:
        raise ConnectionError("redis down")

    async def set_prediction(self, item_id: int, value: bool) -> None:
        raise ConnectionError("redis down")

    async def delete_prediction(self, item_id: int) -> None:
        raise ConnectionError("redis down")


async def _create_task(item_id: int) -> int:
    conn = await asyncpg.connect(DSN)
    try:
        return await ModerationTaskRepository(conn).create_pending(item_id)
    finally:
        await conn.close()


@pytest.mark.integration
def test_simple_predict_survives_redis_error(monkeypatch: pytest.MonkeyPatch) -> None:
    ids = run(reseed())
    with TestClient(app) as client:
        monkeypatch.setattr(predict_api, "cache", BrokenCache())
        before = sample("cache_requests_total", {"result": "error"})
        response = client.post("/simple_predict", json={"item_id": ids["bad"]})
        assert response.status_code == 200
        assert response.json() is True
        assert sample("cache_requests_total", {"result": "error"}) - before >= 1


@pytest.mark.integration
def test_moderation_result_survives_redis_error(monkeypatch: pytest.MonkeyPatch) -> None:
    ids = run(reseed())
    task_id = run(_create_task(ids["bad"]))
    with TestClient(app) as client:
        monkeypatch.setattr(predict_api, "cache", BrokenCache())
        before = sample("cache_requests_total", {"result": "error"})
        response = client.get(f"/moderation_result/{task_id}")
        assert response.status_code == 200
        assert response.json()["status"] == "pending"
        assert sample("cache_requests_total", {"result": "error"}) - before >= 1
