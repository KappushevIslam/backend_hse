import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

from loguru import logger

from observability.trace import get_trace_id

_RESERVED_RECORD_FIELDS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
    }
)


def _trace_id() -> str:
    return get_trace_id() or "-"


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "trace_id": _trace_id(),
            "message": record.getMessage(),
        }
        extra = {
            key: value
            for key, value in record.__dict__.items()
            if key not in _RESERVED_RECORD_FIELDS and not key.startswith("_")
        }
        if extra:
            payload["extra"] = extra
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def _write_loguru(service: str, message) -> None:
    record = message.record
    payload: dict[str, Any] = {
        "ts": record["time"].isoformat(),
        "level": record["level"].name,
        "service": service,
        "logger": "loguru",
        "trace_id": record["extra"].get("trace_id", _trace_id()),
        "message": record["message"],
    }
    extra = {k: v for k, v in record["extra"].items() if k != "trace_id"}
    if extra:
        payload["extra"] = extra
    if record["exception"] is not None:
        payload["exception"] = str(record["exception"])
    sys.stderr.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    sys.stderr.flush()


class UvicornJsonFormatter(JsonFormatter):
    def __init__(self, service: str = "api") -> None:
        super().__init__(service)


class _DynamicStderrHandler(logging.StreamHandler):
    """Пишет в текущий sys.stderr: тесты и перенаправление потока подхватываются."""

    def emit(self, record: logging.LogRecord) -> None:
        self.stream = sys.stderr
        super().emit(record)


def configure_service_logging(service: str) -> None:
    formatter = JsonFormatter(service)
    root = logging.getLogger()
    for handler in list(root.handlers):
        if isinstance(handler, _DynamicStderrHandler):
            root.removeHandler(handler)
    stderr_handler = _DynamicStderrHandler()
    stderr_handler.setFormatter(formatter)
    root.addHandler(stderr_handler)
    root.setLevel(logging.INFO)
    for name in ("uvicorn", "uvicorn.error"):
        uv_logger = logging.getLogger(name)
        uv_logger.handlers.clear()
        uv_logger.propagate = True
    # Запросы уже логирует middleware с trace_id, uvicorn.access не знает контекст.
    logging.getLogger("uvicorn.access").disabled = True

    logger.remove()
    logger.add(
        lambda message: _write_loguru(service, message),
        level="INFO",
        enqueue=False,
    )
