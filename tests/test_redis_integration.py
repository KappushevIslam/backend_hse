import asyncio
import time

import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.prediction_cache import PredictionCache
from conftest import MemoryCache
from helpers import DSN, reseed, run


@pytest.fixture()
def ids() -> dict[str, int]:
    return run(reseed())


@pytest.fixture()
def client():
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture(autouse=True)
def _flush_redis() -> None:
    run(PredictionCache().clear())


@pytest.fixture()
def real_cache(monkeypatch: pytest.MonkeyPatch) -> PredictionCache:
    import routers.predict as predict_router

    cache = PredictionCache()
    monkeypatch.setattr(predict_router, "cache", cache)
    return cache


@pytest.mark.integration
def test_storage_roundtrip_and_delete(real_cache: PredictionCache) -> None:
    async def go() -> None:
        await real_cache.delete(101)
        assert await real_cache.get(101) is None
        await real_cache.set(101, {"task_id": 101, "status": "pending"})
        assert await real_cache.get(101) == {"task_id": 101, "status": "pending"}
        await real_cache.delete(101)
        assert await real_cache.get(101) is None

    run(go())


@pytest.mark.integration
def test_storage_ttl_expires(real_cache: PredictionCache) -> None:
    async def go() -> None:
        await real_cache.set(102, {"task_id": 102}, ttl=1)
        assert await real_cache.get(102) == {"task_id": 102}
        await asyncio.sleep(1.2)
        assert await real_cache.get(102) is None

    run(go())


@pytest.mark.integration
def test_repo_serves_cached_after_row_deleted(
    client: TestClient, ids: dict, real_cache: PredictionCache
) -> None:
    task_id = client.post("/async_predict", json={"item_id": ids["bad"]}).json()["task_id"]

    async def finish() -> None:
        import asyncpg

        from helpers import DSN

        conn = await asyncpg.connect(DSN)
        try:
            await ModerationTaskRepository(conn, real_cache).complete(task_id, True)
        finally:
            await conn.close()

    run(finish())

    first = client.get(f"/moderation_result/{task_id}").json()
    assert first["status"] == "completed"

    async def wipe() -> None:
        import asyncpg

        from helpers import DSN

        conn = await asyncpg.connect(DSN)
        try:
            await conn.execute("DELETE FROM moderation_results WHERE id = $1", task_id)
        finally:
            await conn.close()

    run(wipe())

    assert client.get(f"/moderation_result/{task_id}").json() == first


@pytest.mark.integration
def test_complete_invalidates_cache(
    client: TestClient, ids: dict, real_cache: PredictionCache
) -> None:
    task_id = client.post("/async_predict", json={"item_id": ids["bad"]}).json()["task_id"]
    assert client.get(f"/moderation_result/{task_id}").status_code == 200

    async def go() -> None:
        import asyncpg

        conn = await asyncpg.connect(DSN)
        direct = PredictionCache()
        try:
            await ModerationTaskRepository(conn, direct).complete(task_id, True)
            assert await direct.get(task_id) is None
        finally:
            await conn.close()

    run(go())

    assert client.get(f"/moderation_result/{task_id}").json()["is_violation"] is True


@pytest.mark.integration
def test_close_marks_item_and_drops_predictions(
    client: TestClient, ids: dict, _memory_cache: MemoryCache
) -> None:
    task_id = client.post("/async_predict", json={"item_id": ids["bad"]}).json()["task_id"]

    response = client.post("/close", json={"item_id": ids["bad"]})

    assert response.status_code == 200
    assert response.json() == {"item_id": ids["bad"], "is_closed": True}
    assert client.get(f"/moderation_result/{task_id}").status_code == 404
    assert client.post("/simple_predict", json={"item_id": ids["bad"]}).status_code == 404
    assert client.post("/async_predict", json={"item_id": ids["bad"]}).status_code == 404
    assert _memory_cache.data == {}


@pytest.mark.integration
def test_close_is_idempotent(client: TestClient, ids: dict) -> None:
    assert client.post("/close", json={"item_id": ids["bad"]}).status_code == 200
    second = client.post("/close", json={"item_id": ids["bad"]})

    assert second.status_code == 200
    assert second.json() == {"item_id": ids["bad"], "is_closed": True}


@pytest.mark.integration
def test_close_404_for_missing_item(client: TestClient, ids: dict) -> None:
    response = client.post("/close", json={"item_id": 999999})

    assert response.status_code == 404
    assert response.json() == {"detail": "Объявление не найдено"}


@pytest.mark.integration
def test_close_400_for_invalid_input(client: TestClient, ids: dict) -> None:
    for bad_body in ({"item_id": -1}, {"item_id": "abc"}, {}):
        assert client.post("/close", json=bad_body).status_code == 400


@pytest.mark.integration
def test_cached_read_is_faster_than_model_delay(
    client: TestClient, ids: dict, real_cache: PredictionCache
) -> None:
    task_id = client.post("/async_predict", json={"item_id": ids["bad"]}).json()["task_id"]
    client.get(f"/moderation_result/{task_id}")

    started = time.perf_counter()
    for _ in range(5):
        assert client.get(f"/moderation_result/{task_id}").status_code == 200
    elapsed = time.perf_counter() - started

    assert elapsed < 0.5
