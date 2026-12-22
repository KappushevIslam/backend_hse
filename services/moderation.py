import asyncio
import random
import time

from loguru import logger

from config import (
    model_delay_max_s,
    model_delay_min_s,
    model_failure_rate,
    model_timeout_s,
)
from exceptions import ModelError, ModelTimeoutError, PredictionError
from observability.metrics import (
    MODEL_PREDICTION_DURATION_SECONDS,
    MODEL_PREDICTIONS_TOTAL,
)
from repositories.rules import RuleRepository
from schemas.predict import PredictRequest


def model_think_time() -> float:
    return random.uniform(model_delay_min_s(), model_delay_max_s())


async def _run_model() -> None:
    await asyncio.sleep(model_think_time())
    if random.random() < model_failure_rate():
        raise ModelError("Модель вернула ошибку")


class ModerationService:
    """Наивная проверка объявления на нарушения.

    Шаг 1: читаем правила из репозитория.
    Шаг 2: подтверждённый продавец получает False, нарушений нет.
    Шаг 3: неподтверждённый продавец получает True, если изображений меньше порога.
    """

    def __init__(self, rules_repository: RuleRepository | None = None) -> None:
        self._rules_repository = rules_repository or RuleRepository()

    async def predict(self, payload: PredictRequest) -> bool:
        started = time.perf_counter()
        try:
            async with asyncio.timeout(model_timeout_s()):
                await _run_model()
        except TimeoutError as exc:
            MODEL_PREDICTIONS_TOTAL.labels("timeout").inc()
            raise ModelTimeoutError("Модель не ответила вовремя") from exc
        except ModelError:
            MODEL_PREDICTIONS_TOTAL.labels("error").inc()
            raise
        finally:
            MODEL_PREDICTION_DURATION_SECONDS.observe(time.perf_counter() - started)
        try:
            rules = self._rules_repository.get_rules()
        except Exception as exc:
            raise PredictionError("Не удалось загрузить правила модерации") from exc

        is_violation = (
            not payload.is_verified_seller
            and payload.images_qty < rules.min_images_for_unverified
        )
        MODEL_PREDICTIONS_TOTAL.labels("violation" if is_violation else "ok").inc()
        logger.bind(seller_id=payload.seller_id, item_id=payload.item_id).info(
            "prediction: violation={}", is_violation
        )
        return is_violation
