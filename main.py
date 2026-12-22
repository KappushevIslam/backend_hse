import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from loguru import logger
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

import routers.predict as predict_api
from config import pool_acquire_timeout_s, redis_timeout_s
from exceptions import PredictionError, ServiceUnavailableError
from observability.logging import configure_service_logging
from observability.middleware import PrometheusMiddleware, TraceIdMiddleware
from repositories.database import close_pool, get_pool
from routers.predict import router as predict_router

configure_service_logging("api")


@asynccontextmanager
async def lifespan(_: FastAPI):
    configure_service_logging("api")
    try:
        await get_pool()
    except Exception as exc:
        logger.warning("Пул БД не создан на старте: {}", exc)
    yield
    await close_pool()


app = FastAPI(
    title="Ad moderation service",
    description="Проверка объявлений на нарушения.",
    version="0.1.0",
    lifespan=lifespan,
)
app.add_middleware(PrometheusMiddleware)
app.add_middleware(TraceIdMiddleware)
app.include_router(predict_router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health/live", include_in_schema=False)
async def health_live() -> dict[str, str]:
    return {"status": "alive"}


async def _postgres_ready() -> bool:
    try:
        async with asyncio.timeout(pool_acquire_timeout_s()):
            pool = await get_pool()
            async with pool.acquire(timeout=pool_acquire_timeout_s()) as conn:
                await conn.fetchval("SELECT 1")
        return True
    except Exception:
        return False


async def _redis_ready() -> bool:
    try:
        async with asyncio.timeout(redis_timeout_s()):
            await predict_api.cache.ping()
        return True
    except Exception:
        return False


@app.get("/health/ready", include_in_schema=False)
async def health_ready() -> JSONResponse:
    postgres_ok = await _postgres_ready()
    redis_ok = await _redis_ready()
    if not postgres_ok:
        status = "not_ready"
    elif not redis_ok:
        status = "degraded"
    else:
        status = "ready"
    body = {
        "status": status,
        "dependencies": {
            "postgres": "ok" if postgres_ok else "unavailable",
            "redis": "ok" if redis_ok else "unavailable",
        },
    }
    return JSONResponse(status_code=200 if postgres_ok else 503, content=body)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    # Контракт сервиса требует 400 на неверный вход, FastAPI по умолчанию отдаёт 422.
    return JSONResponse(status_code=400, content={"detail": jsonable_encoder(exc.errors())})


@app.exception_handler(PredictionError)
async def prediction_error_handler(request: Request, exc: PredictionError) -> JSONResponse:
    logger.warning("Ошибка бизнес-логики: {}", exc)
    return JSONResponse(status_code=500, content={"detail": str(exc)})


@app.exception_handler(ServiceUnavailableError)
async def service_unavailable_handler(
    request: Request, exc: ServiceUnavailableError
) -> JSONResponse:
    logger.warning("Сервис недоступен: {}", exc)
    return JSONResponse(status_code=503, content={"detail": str(exc)})


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.opt(exception=exc).error("Необработанная ошибка")
    return JSONResponse(status_code=500, content={"detail": "Внутренняя ошибка сервера"})
