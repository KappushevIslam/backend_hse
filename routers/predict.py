import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, BackgroundTasks, HTTPException, Path

from exceptions import PredictionError
from repositories.database import get_pool
from repositories.items import ItemRepository
from repositories.moderation_tasks import MODERATION_REQUESTS_TOPIC, ModerationTaskRepository
from repositories.outbox import OutboxRepository
from repositories.prediction_cache import PredictionCache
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
    result = service.predict(payload)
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
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            data = await ItemRepository(conn).get_for_prediction(payload.item_id)
    except Exception as exc:
        raise PredictionError("Не удалось получить данные объявления") from exc
    if data is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    result = service.predict(PredictRequest(**data))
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
        async with pool.acquire() as conn:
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
                    },
                    event_id=event_id,
                )
    except HTTPException:
        raise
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
        async with pool.acquire() as conn:
            row = await ModerationTaskRepository(conn, cache).get_by_id(task_id)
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
        async with pool.acquire() as conn:
            async with conn.transaction():
                closed = await ItemRepository(conn).set_closed(payload.item_id)
                if closed is None:
                    raise HTTPException(status_code=404, detail="Объявление не найдено")
                await ModerationTaskRepository(conn, cache).delete_for_item(
                    payload.item_id
                )
    except HTTPException:
        raise
    except Exception as exc:
        raise PredictionError("Не удалось закрыть объявление") from exc
    return {"item_id": payload.item_id, "is_closed": True}
