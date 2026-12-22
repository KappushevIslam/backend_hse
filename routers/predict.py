from fastapi import APIRouter, BackgroundTasks, Path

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
from services.moderation_tasks import ModerationTaskService, PredictService
from services.predictions import ModelBulkhead

router = APIRouter(tags=["predict"])
service = ModerationService()
cache = PredictionCache()
bulkhead = ModelBulkhead()


def _predict_service() -> PredictService:
    return PredictService(
        model=service,
        cache=cache,
        bulkhead=bulkhead,
        get_pool=get_pool,
        acquire_timeout=acquire_timeout,
        item_repository=ItemRepository,
        prediction_repository=PredictionRepository,
    )


def _moderation_task_service() -> ModerationTaskService:
    return ModerationTaskService(
        cache=cache,
        get_pool=get_pool,
        acquire_timeout=acquire_timeout,
        item_repository=ItemRepository,
        task_repository=ModerationTaskRepository,
        outbox_repository=OutboxRepository,
        prediction_repository=PredictionRepository,
        trace_id_provider=get_trace_id,
        topic=MODERATION_REQUESTS_TOPIC,
    )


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
    result = await _predict_service().predict(payload)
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
    result = await _predict_service().simple_predict(payload)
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
    task_id = await _moderation_task_service().create_task(payload.item_id)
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
    return await _moderation_task_service().get_result(task_id)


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
    await _moderation_task_service().close_item(payload.item_id)
    return {"item_id": payload.item_id, "is_closed": True}
