from loguru import logger

from observability.metrics import CACHE_REQUESTS_TOTAL


class PredictionRepository:
    """Результат предсказания по item_id: читает кэш первым шагом, ошибки Redis не роняют запрос."""

    def __init__(self, cache) -> None:
        self._cache = cache

    async def get(self, item_id: int) -> bool | None:
        try:
            cached = await self._cache.get_prediction(item_id)
        except Exception as exc:
            CACHE_REQUESTS_TOTAL.labels("error").inc()
            logger.warning("Кэш предсказаний недоступен (get item_id={}): {}", item_id, exc)
            return None
        if cached is None:
            CACHE_REQUESTS_TOTAL.labels("miss").inc()
        else:
            CACHE_REQUESTS_TOTAL.labels("hit").inc()
        return cached

    async def set(self, item_id: int, is_violation: bool) -> None:
        try:
            await self._cache.set_prediction(item_id, is_violation)
        except Exception as exc:
            CACHE_REQUESTS_TOTAL.labels("error").inc()
            logger.warning("Кэш предсказаний недоступен (set item_id={}): {}", item_id, exc)

    async def delete(self, item_id: int) -> None:
        try:
            await self._cache.delete_prediction(item_id)
        except Exception as exc:
            CACHE_REQUESTS_TOTAL.labels("error").inc()
            logger.warning(
                "Кэш предсказаний недоступен (delete item_id={}): {}", item_id, exc
            )
