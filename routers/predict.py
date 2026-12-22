import asyncio
import math
import uuid
import weakref
from datetime import datetime, timezone

from fastapi import APIRouter, BackgroundTasks, HTTPException, Path
from loguru import logger

from config import model_max_concurrency, model_queue_timeout_s
from exceptions import (
    ModelError,
    ModelTimeoutError,
    PredictionError,
    ServiceUnavailableError,
)
from observability.metrics import MODEL_IN_FLIGHT, MODEL_REJECTED_TOTAL
from observability.trace import get_trace_id
from repositories.database import acquire_timeout, get_pool
from repositories.items import ItemRepository
from repositories.moderation_tasks import MODERATION_REQUESTS_TOPIC, ModerationTaskRepository
from repositories.outbox import OutboxRepository
from repositories.prediction_cache import PredictionCache
from repositories.predictions import PredictionRepository
from schemas.predict import (
    AsyncPredictResponse,
    ModerationResultResponse,
    PredictRequest,
    SimplePredictRequest,
)
from services.audit import append_audit
from services.moderation import ModerationService

router = APIRouter(tags=["predict"])
service = ModerationService()
cache = PredictionCache()
_semaphores: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, tuple[int, asyncio.Semaphore]
] = weakref.WeakKeyDictionary()


def _bulkhead_semaphore() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    limit = model_max_concurrency()
    entry = _semaphores.get(loop)
    if entry is None or entry[0] != limit:
        semaphore = asyncio.Semaphore(limit)
        _semaphores[loop] = (limit, semaphore)
        return semaphore
    return entry[1]


async def _predict_or_503(payload: PredictRequest) -> bool:
    semaphore = _bulkhead_semaphore()
    timeout = model_queue_timeout_s()
    try:
        if timeout <= 0:
            if semaphore.locked():
                raise TimeoutError
            await semaphore.acquire()
        else:
            async with asyncio.timeout(timeout):
                await semaphore.acquire()
    except TimeoutError as exc:
        MODEL_REJECTED_TOTAL.inc()
        retry_after = max(1, math.ceil(timeout))
        logger.warning("Bulkhead модели занят, запрос отклонён")
        raise HTTPException(
            status_code=503,
            detail="Модель занята, повторите запрос позже или используйте /async_predict",
            headers={"Retry-After": str(retry_after)},
        ) from exc
    MODEL_IN_FLIGHT.inc()
    try:
        return await service.predict(payload)
    except ModelTimeoutError as exc:
        raise HTTPException(
            status_code=503,
            detail="Модель не ответила вовремя. Повторите позже или используйте /async_predict",
        ) from exc
    except ModelError as exc:
        raise HTTPException(status_code=503, detail="Модель временно недоступна") from exc
    finally:
        MODEL_IN_FLIGHT.dec()
        semaphore.release()


@router.post(
    "/predict",
    response_model=bool,
    summary="Проверка объявления на нарушения",
    responses={
        400: {"description": "Неверный формат входных данных"},
        500: {"description": "Ошибка на уровне бизнес-логики"},
    },
)
async def predict(payload: PredictRequest, background: BackgroundTasks) -> bool:
    """Возвращает True, если в объявлении найдено нарушение, иначе False."""
    result = await _predict_or_503(payload)
    background.add_task(append_audit, "predict", payload.item_id, result)
    return result


@router.post(
    "/simple_predict",
    response_model=bool,
    summary="Проверка объявления на нарушения по идентификатору",
    responses={
        400: {"description": "Неверный формат входных данных"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Ошибка на уровне бизнес-логики"},
    },
)
async def simple_predict(payload: SimplePredictRequest, background: BackgroundTasks) -> bool:
    """Догружает объявление и продавца одним запросом и переиспользует predict."""
    predictions = PredictionRepository(cache)
    cached = await predictions.get(payload.item_id)
    if cached is not None:
        background.add_task(append_audit, "simple_predict", payload.item_id, cached)
        return cached
    try:
        pool = await get_pool()
        async with pool.acquire(timeout=acquire_timeout()) as conn:
            data = await ItemRepository(conn).get_for_prediction(payload.item_id)
    except TimeoutError as exc:
        raise ServiceUnavailableError("Пул соединений с БД занят") from exc
    except Exception as exc:
        raise PredictionError("Не удалось получить данные объявления") from exc
    if data is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    result = await _predict_or_503(PredictRequest(**data))
    await predictions.set(payload.item_id, result)
    background.add_task(append_audit, "simple_predict", payload.item_id, result)
    return result


@router.post(
    "/async_predict",
    response_model=AsyncPredictResponse,
    summary="Постановка объявления в очередь модерации",
    responses={
        400: {"description": "Неверный формат входных данных"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Ошибка на уровне бизнес-логики"},
    },
)
async def async_predict(payload: SimplePredictRequest) -> dict:
    """Создает задачу и событие outbox в одной транзакции. В Kafka не ходит."""
    try:
        pool = await get_pool()
        async with pool.acquire(timeout=acquire_timeout()) as conn:
            async with conn.transaction():
                data = await ItemRepository(conn).get_for_prediction(payload.item_id)
                if data is None:
                    raise HTTPException(status_code=404, detail="Объявление не найдено")
                tasks = ModerationTaskRepository(conn)
                task_id = await tasks.create_pending(payload.item_id)
                event_id = uuid.uuid4().hex
                await OutboxRepository(conn).insert(
                    topic=MODERATION_REQUESTS_TOPIC,
                    key=str(payload.item_id),
                    payload={
                        "event_id": event_id,
                        "task_id": task_id,
                        "item_id": payload.item_id,
                        "created_at": datetime.now(timezone.utc).isoformat(),
                        "trace_id": get_trace_id() or "",
                    },
                    event_id=event_id,
                )
    except HTTPException:
        raise
    except TimeoutError as exc:
        raise ServiceUnavailableError("Пул соединений с БД занят") from exc
    except Exception as exc:
        raise PredictionError("Не удалось создать задачу модерации") from exc
    return {"task_id": task_id, "status": "pending"}


@router.get(
    "/moderation_result/{task_id}",
    response_model=ModerationResultResponse,
    summary="Результат задачи модерации",
    responses={
        400: {"description": "Неверный формат входных данных"},
        404: {"description": "Задача не найдена"},
        500: {"description": "Ошибка на уровне бизнес-логики"},
    },
)
async def moderation_result(task_id: int = Path(ge=0)) -> dict:
    """Возвращает статус задачи и предсказание, если оно готово."""
    try:
        pool = await get_pool()
        async with pool.acquire(timeout=acquire_timeout()) as conn:
            row = await ModerationTaskRepository(conn, cache).get_by_id(task_id)
    except TimeoutError as exc:
        raise ServiceUnavailableError("Пул соединений с БД занят") from exc
    except Exception as exc:
        raise PredictionError("Не удалось получить результат модерации") from exc
    if row is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return row


@router.post(
    "/close",
    summary="Закрытие объявления",
    responses={
        400: {"description": "Неверный формат входных данных"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Ошибка на уровне бизнес-логики"},
    },
)
async def close_item(payload: SimplePredictRequest) -> dict:
    """Помечает объявление закрытым и удаляет его предсказания из БД и кэша."""
    try:
        pool = await get_pool()
        async with pool.acquire(timeout=acquire_timeout()) as conn:
            async with conn.transaction():
                closed = await ItemRepository(conn).set_closed(payload.item_id)
                if closed is None:
                    raise HTTPException(status_code=404, detail="Объявление не найдено")
                await ModerationTaskRepository(conn, cache).delete_for_item(
                    payload.item_id
                )
    except HTTPException:
        raise
    except TimeoutError as exc:
        raise ServiceUnavailableError("Пул соединений с БД занят") from exc
    except Exception as exc:
        raise PredictionError("Не удалось закрыть объявление") from exc
    await PredictionRepository(cache).delete(payload.item_id)
    return {"item_id": payload.item_id, "is_closed": True}
