from unittest.mock import AsyncMock

import pytest

from repositories.moderation_tasks import ModerationTaskRepository
from repositories.prediction_cache import CACHE_TTL_S, PredictionCache
from services import moderation as moderation_module

_real_think_time = moderation_module.model_think_time

TASK_ROW = {"task_id": 1, "status": "completed", "is_violation": True, "error_message": None}


def make_cache() -> AsyncMock:
    cache = AsyncMock(spec=PredictionCache)
    cache.get.return_value = None
    return cache


async def test_get_by_id_cache_hit_skips_db() -> None:
    conn = AsyncMock()
    cache = make_cache()
    cache.get.return_value = dict(TASK_ROW)

    result = await ModerationTaskRepository(conn, cache).get_by_id(1)

    assert result == TASK_ROW
    cache.get.assert_awaited_once_with(1)
    conn.fetchrow.assert_not_awaited()
    cache.set.assert_not_awaited()


async def test_get_by_id_cache_miss_reads_db_and_populates_cache() -> None:
    conn = AsyncMock()
    conn.fetchrow.return_value = dict(TASK_ROW)
    cache = make_cache()

    result = await ModerationTaskRepository(conn, cache).get_by_id(1)

    assert result == TASK_ROW
    conn.fetchrow.assert_awaited_once()
    cache.set.assert_awaited_once_with(1, TASK_ROW, CACHE_TTL_S)


async def test_get_by_id_does_not_cache_pending() -> None:
    conn = AsyncMock()
    conn.fetchrow.return_value = {
        "task_id": 1,
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }
    cache = make_cache()

    result = await ModerationTaskRepository(conn, cache).get_by_id(1)

    assert result["status"] == "pending"
    cache.set.assert_not_awaited()


async def test_get_by_id_missing_returns_none_without_caching() -> None:
    conn = AsyncMock()
    conn.fetchrow.return_value = None
    cache = make_cache()

    assert await ModerationTaskRepository(conn, cache).get_by_id(999) is None

    cache.set.assert_not_awaited()


async def test_complete_updates_db_and_invalidates_cache() -> None:
    conn = AsyncMock()
    cache = make_cache()

    await ModerationTaskRepository(conn, cache).complete(1, False)

    conn.execute.assert_awaited_once()
    cache.delete.assert_awaited_once_with(1)


async def test_fail_updates_db_and_invalidates_cache() -> None:
    conn = AsyncMock()
    cache = make_cache()

    await ModerationTaskRepository(conn, cache).fail(1, "плохо")

    conn.execute.assert_awaited_once()
    cache.delete.assert_awaited_once_with(1)


async def test_delete_for_item_deletes_rows_and_cache_keys() -> None:
    conn = AsyncMock()
    conn.fetch.return_value = [{"id": 3}, {"id": 5}]
    cache = make_cache()

    task_ids = await ModerationTaskRepository(conn, cache).delete_for_item(7)

    assert task_ids == [3, 5]
    conn.fetch.assert_awaited_once()
    cache.delete_many.assert_awaited_once_with([3, 5])


async def test_get_by_id_without_cache_reads_db_directly() -> None:
    conn = AsyncMock()
    conn.fetchrow.return_value = dict(TASK_ROW)

    assert await ModerationTaskRepository(conn).get_by_id(1) == TASK_ROW


def test_model_think_time_within_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[float, float]] = []
    monkeypatch.setattr(
        moderation_module.random, "uniform", lambda a, b: seen.append((a, b)) or 2.5
    )

    assert _real_think_time() == 2.5
    assert seen == [(0.1, 6.0)]
