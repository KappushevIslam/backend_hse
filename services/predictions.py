import asyncio
import math
import weakref
from collections.abc import Awaitable, Callable
from typing import TypeVar

from fastapi import HTTPException
from loguru import logger

from config import model_max_concurrency, model_queue_timeout_s
from exceptions import ModelError, ModelTimeoutError
from observability.metrics import MODEL_IN_FLIGHT, MODEL_REJECTED_TOTAL

T = TypeVar("T")


class ModelBulkhead:
    """Ограничивает одновременные вызовы модели и очередь ожидания слота.

    Семафор создаётся на event loop, поэтому тестовые клиенты и смена лимита
    через MODEL_MAX_CONCURRENCY не смешивают состояния между циклами.
    """

    _semaphores: weakref.WeakKeyDictionary[
        asyncio.AbstractEventLoop, tuple[int, asyncio.Semaphore]
    ] = weakref.WeakKeyDictionary()

    def _semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        limit = model_max_concurrency()
        entry = self._semaphores.get(loop)
        if entry is None or entry[0] != limit:
            semaphore = asyncio.Semaphore(limit)
            self._semaphores[loop] = (limit, semaphore)
            return semaphore
        return entry[1]

    async def run(self, call: Callable[[], Awaitable[T]]) -> T:
        semaphore = self._semaphore()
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
            return await call()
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
