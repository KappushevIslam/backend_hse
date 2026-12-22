import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException

from exceptions import PredictionError, ServiceUnavailableError
from observability.trace import get_trace_id
from repositories.database import acquire_timeout, get_pool
from repositories.items import ItemRepository
from repositories.moderation_tasks import (
    MODERATION_REQUESTS_TOPIC,
    ModerationTaskRepository,
)
from repositories.outbox import OutboxRepository
from repositories.prediction_cache import PredictionCache
from repositories.predictions import PredictionRepository
from schemas.predict import PredictRequest, SimplePredictRequest
from services.moderation import ModerationService
from services.predictions import ModelBulkhead


class PredictService:
    """Сценарии синхронного предсказания: bulkhead и кэш результатов."""

    def __init__(
        self,
        model: ModerationService | None = None,
        cache: PredictionCache | None = None,
        bulkhead: ModelBulkhead | None = None,
        get_pool: Callable[[], Awaitable[Any]] | None = None,
        acquire_timeout: Callable[[], float] | None = None,
        item_repository: type[ItemRepository] | None = None,
        prediction_repository: type[PredictionRepository] | None = None,
    ) -> None:
        self._model = model if model is not None else ModerationService()
        self._cache = cache
        self._bulkhead = bulkhead if bulkhead is not None else ModelBulkhead()
        self._get_pool = get_pool
        self._acquire_timeout = acquire_timeout
        self._item_repository = item_repository
        self._prediction_repository = prediction_repository

    async def _pool(self) -> Any:
        return await (self._get_pool or get_pool)()

    def _acquire_timeout_s(self) -> float:
        return (self._acquire_timeout or acquire_timeout)()

    def _predictions(self) -> PredictionRepository | None:
        if self._cache is None:
            return None
        repository = self._prediction_repository or PredictionRepository
        return repository(self._cache)

    async def predict(self, payload: PredictRequest) -> bool:
        return await self._bulkhead.run(lambda: self._model.predict(payload))

    async def simple_predict(self, payload: SimplePredictRequest) -> bool:
        predictions = self._predictions()
        if predictions is not None:
            cached = await predictions.get(payload.item_id)
            if cached is not None:
                return cached
        items = self._item_repository or ItemRepository
        try:
            pool = await self._pool()
            async with pool.acquire(timeout=self._acquire_timeout_s()) as conn:
                data = await items(conn).get_for_prediction(payload.item_id)
        except TimeoutError as exc:
            raise ServiceUnavailableError("Пул соединений с БД занят") from exc
        except Exception as exc:
            raise PredictionError("Не удалось получить данные объявления") from exc
        if data is None:
            raise HTTPException(status_code=404, detail="Объявление не найдено")
        result = await self.predict(PredictRequest(**data))
        if predictions is not None:
            await predictions.set(payload.item_id, result)
        return result


class ModerationTaskService:
    """Сценарии асинхронной модерации и закрытия объявления."""

    def __init__(
        self,
        cache: PredictionCache | None = None,
        get_pool: Callable[[], Awaitable[Any]] | None = None,
        acquire_timeout: Callable[[], float] | None = None,
        *,
        item_repository: type[ItemRepository] | None = None,
        task_repository: type[ModerationTaskRepository] | None = None,
        outbox_repository: type[OutboxRepository] | None = None,
        prediction_repository: type[PredictionRepository] | None = None,
        trace_id_provider: Callable[[], str | None] | None = None,
        topic: str | None = None,
    ) -> None:
        self._cache = cache
        self._get_pool = get_pool
        self._acquire_timeout = acquire_timeout
        self._item_repository = item_repository
        self._task_repository = task_repository
        self._outbox_repository = outbox_repository
        self._prediction_repository = prediction_repository
        self._trace_id_provider = trace_id_provider
        self._topic = topic

    async def _pool(self) -> Any:
        return await (self._get_pool or get_pool)()

    def _acquire_timeout_s(self) -> float:
        return (self._acquire_timeout or acquire_timeout)()

    async def create_task(self, item_id: int) -> int:
        items = self._item_repository or ItemRepository
        tasks_repo = self._task_repository or ModerationTaskRepository
        outbox_repo = self._outbox_repository or OutboxRepository
        trace_id = self._trace_id_provider or get_trace_id
        try:
            pool = await self._pool()
            async with pool.acquire(timeout=self._acquire_timeout_s()) as conn:
                async with conn.transaction():
                    data = await items(conn).get_for_prediction(item_id)
                    if data is None:
                        raise HTTPException(status_code=404, detail="Объявление не найдено")
                    tasks = tasks_repo(conn)
                    task_id = await tasks.create_pending(item_id)
                    event_id = uuid.uuid4().hex
                    await outbox_repo(conn).insert(
                        topic=self._topic or MODERATION_REQUESTS_TOPIC,
                        key=str(item_id),
                        payload={
                            "event_id": event_id,
                            "task_id": task_id,
                            "item_id": item_id,
                            "created_at": datetime.now(timezone.utc).isoformat(),
                            "trace_id": trace_id() or "",
                        },
                        event_id=event_id,
                    )
        except HTTPException:
            raise
        except TimeoutError as exc:
            raise ServiceUnavailableError("Пул соединений с БД занят") from exc
        except Exception as exc:
            raise PredictionError("Не удалось создать задачу модерации") from exc
        return task_id

    async def get_result(self, task_id: int) -> dict:
        tasks_repo = self._task_repository or ModerationTaskRepository
        try:
            pool = await self._pool()
            async with pool.acquire(timeout=self._acquire_timeout_s()) as conn:
                row = await tasks_repo(conn, self._cache).get_by_id(task_id)
        except TimeoutError as exc:
            raise ServiceUnavailableError("Пул соединений с БД занят") from exc
        except Exception as exc:
            raise PredictionError("Не удалось получить результат модерации") from exc
        if row is None:
            raise HTTPException(status_code=404, detail="Задача не найдена")
        return row

    async def close_item(self, item_id: int) -> None:
        items = self._item_repository or ItemRepository
        tasks_repo = self._task_repository or ModerationTaskRepository
        predictions_repo = self._prediction_repository or PredictionRepository
        try:
            pool = await self._pool()
            async with pool.acquire(timeout=self._acquire_timeout_s()) as conn:
                async with conn.transaction():
                    closed = await items(conn).set_closed(item_id)
                    if closed is None:
                        raise HTTPException(status_code=404, detail="Объявление не найдено")
                    await tasks_repo(conn, self._cache).delete_for_item(item_id)
        except HTTPException:
            raise
        except TimeoutError as exc:
            raise ServiceUnavailableError("Пул соединений с БД занят") from exc
        except Exception as exc:
            raise PredictionError("Не удалось закрыть объявление") from exc
        if self._cache is not None:
            await predictions_repo(self._cache).delete(item_id)
