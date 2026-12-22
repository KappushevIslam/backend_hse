import time

from loguru import logger
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from observability.metrics import (
    HTTP_IN_FLIGHT_REQUESTS,
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
    HTTP_SUCCESSFUL_REQUEST_DURATION_SECONDS,
)
from observability.trace import new_trace_id, trace_context

SKIP_PATHS = frozenset({"/metrics", "/health/live", "/health/ready"})


class PrometheusMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        if request.url.path in SKIP_PATHS:
            return await call_next(request)
        method = request.method
        status = 500
        started = time.perf_counter()
        HTTP_IN_FLIGHT_REQUESTS.inc()
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            HTTP_IN_FLIGHT_REQUESTS.dec()
            elapsed = time.perf_counter() - started
            route = request.scope.get("route")
            path = getattr(route, "path", None) or "unmatched"
            HTTP_REQUESTS_TOTAL.labels(method, path, str(status)).inc()
            HTTP_REQUEST_DURATION_SECONDS.labels(method, path).observe(elapsed)
            if 200 <= status < 300:
                HTTP_SUCCESSFUL_REQUEST_DURATION_SECONDS.labels(method, path).observe(
                    elapsed
                )


class TraceIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        trace_id = request.headers.get("X-Request-ID") or new_trace_id()
        with trace_context(trace_id):
            logger.info("Запрос {} {}", request.method, request.url.path)
            response = await call_next(request)
            response.headers["X-Request-ID"] = trace_id
            response.headers["X-Trace-ID"] = trace_id
            logger.info(
                "Ответ {} {} -> {}",
                request.method,
                request.url.path,
                response.status_code,
            )
            return response
