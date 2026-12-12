"""Мониторинг задач модерации по расписанию.

Собирает метрики из БД и дописывает одну JSON-строку в лог. Второй экземпляр
сразу выходит благодаря flock. БД недоступна: строка с ok false, без трейсбека.

Запуск из корня проекта: python -m jobs.moderation_monitor
"""

import asyncio
import fcntl
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import asyncpg

from repositories.database import dsn

LOCK_PATH = "logs/moderation_monitor.lock"
LOG_PATH = "logs/moderation_monitor.log"
ALERT_PENDING_S = 600.0


async def collect() -> dict:
    """Читает метрики одним подключением: pending, outbox, failed за час."""
    conn = await asyncpg.connect(dsn())
    try:
        pending = await conn.fetchrow(
            "SELECT count(*) AS n, max(extract(epoch FROM now() - created_at)) AS oldest"
            " FROM moderation_results WHERE status = 'pending'"
        )
        outbox = await conn.fetchrow(
            "SELECT count(*) AS n, max(extract(epoch FROM now() - created_at)) AS oldest"
            " FROM outbox WHERE published_at IS NULL"
        )
        failed = await conn.fetchrow(
            "SELECT count(*) AS n FROM moderation_results"
            " WHERE status = 'failed' AND processed_at > now() - interval '1 hour'"
        )
        assert pending is not None and outbox is not None and failed is not None
        oldest_pending = (
            float(pending["oldest"]) if pending["oldest"] is not None else None
        )
        oldest_outbox = float(outbox["oldest"]) if outbox["oldest"] is not None else None
        return {
            "pending": int(pending["n"]),
            "oldest_pending_s": oldest_pending,
            "outbox_pending": int(outbox["n"]),
            "oldest_outbox_s": oldest_outbox,
            "failed_last_hour": int(failed["n"]),
            "alert": oldest_pending is not None and oldest_pending > ALERT_PENDING_S,
        }
    finally:
        await conn.close()


async def amain() -> int:
    log_path = Path(os.getenv("MONITOR_LOG", LOG_PATH))
    lock_path = Path(os.getenv("MONITOR_LOCK", LOCK_PATH))
    log_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        lock = open(lock_path, "w")  # noqa: SIM115, держать открытым до конца
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0
    with lock:
        now = datetime.now(timezone.utc).isoformat()
        try:
            line: dict = {"ok": True, "ts": now, **await collect()}
        except Exception as exc:
            line = {"ok": False, "ts": now, "error": str(exc)}
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(line, ensure_ascii=False) + "\n")
    return 0


def main() -> int:
    return asyncio.run(amain())


if __name__ == "__main__":
    raise SystemExit(main())
