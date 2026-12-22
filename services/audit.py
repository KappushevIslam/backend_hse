import json
from datetime import datetime, timezone
from pathlib import Path

from loguru import logger

from config import predictions_log_path


def append_audit(handle: str, item_id: int, is_violation: bool) -> None:
    """Дописывает одну JSON-строку в аудит-лог предсказаний.

    Ошибка записи не меняет ответ клиенту: функция вызывается через BackgroundTasks.
    """
    try:
        path = Path(predictions_log_path())
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "handle": handle,
            "item_id": item_id,
            "is_violation": is_violation,
        }
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception as exc:
        logger.warning("Аудит-запись потеряна: {}", exc)
