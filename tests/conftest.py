import pytest

import routers.predict as predict_router
from services import moderation as moderation_module


class MemoryCache:
    """Подмена PredictionCache в тестах без Redis: тот же интерфейс на словаре."""

    def __init__(self) -> None:
        self.data: dict[int, dict] = {}
        self.predictions: dict[int, bool] = {}

    async def get(self, task_id: int) -> dict | None:
        return self.data.get(task_id)

    async def set(self, task_id: int, data: dict, ttl: int = 0) -> None:
        self.data[task_id] = data

    async def delete(self, task_id: int) -> None:
        self.data.pop(task_id, None)

    async def delete_many(self, task_ids: list[int]) -> None:
        for task_id in task_ids:
            self.data.pop(task_id, None)

    async def get_prediction(self, item_id: int) -> bool | None:
        return self.predictions.get(item_id)

    async def set_prediction(self, item_id: int, is_violation: bool, ttl: int = 0) -> None:
        self.predictions[item_id] = is_violation

    async def delete_prediction(self, item_id: int) -> None:
        self.predictions.pop(item_id, None)

    async def ping(self) -> None:
        return None


@pytest.fixture(autouse=True)
def _no_model_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(moderation_module, "model_think_time", lambda: 0.0)


@pytest.fixture(autouse=True)
def _memory_cache(monkeypatch: pytest.MonkeyPatch) -> MemoryCache:
    fake = MemoryCache()
    monkeypatch.setattr(predict_router, "cache", fake)
    return fake
