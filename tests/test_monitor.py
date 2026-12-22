import fcntl
import json

import asyncpg
import pytest

from jobs import moderation_monitor as monitor
from jobs.moderation_monitor import amain
from repositories.moderation_tasks import ModerationTaskRepository
from helpers import DSN, reseed, run

pytestmark = pytest.mark.integration


@pytest.fixture()
def ids() -> dict[str, int]:
    return run(reseed())


async def _make_old_pending(item_id: int, task_delay_min: float) -> int:
    conn = await asyncpg.connect(DSN)
    try:
        task_id = await ModerationTaskRepository(conn).create_pending(item_id)
        await conn.execute(
            "UPDATE moderation_results SET created_at = now() - ($1 || ' minutes')::interval"
            " WHERE id = $2",
            str(task_delay_min),
            task_id,
        )
        return task_id
    finally:
        await conn.close()


async def _make_recent_failed(item_id: int) -> None:
    conn = await asyncpg.connect(DSN)
    try:
        task_id = await ModerationTaskRepository(conn).create_pending(item_id)
        await ModerationTaskRepository(conn).fail(task_id, "модель недоступна")
    finally:
        await conn.close()


def read_last_line(path) -> dict:
    return json.loads(path.read_text(encoding="utf-8").strip().splitlines()[-1])


def test_monitor_reports_metrics_and_alert(
    ids: dict, tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "monitor.log"
    lock = tmp_path / "monitor.lock"
    monkeypatch.setenv("MONITOR_LOG", str(log))
    monkeypatch.setenv("MONITOR_LOCK", str(lock))
    run(_make_old_pending(ids["bad"], 11))
    run(_make_recent_failed(ids["good_images"]))

    assert run(amain()) == 0

    line = read_last_line(log)
    assert line["ok"] is True
    assert line["pending"] >= 1
    assert line["oldest_pending_s"] is not None and line["oldest_pending_s"] > 600
    assert line["failed_last_hour"] >= 1
    assert line["alert"] is True
    assert "ts" in line


def test_monitor_reports_no_alert_for_fresh_tasks(
    ids: dict, tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "monitor.log"
    monkeypatch.setenv("MONITOR_LOG", str(log))
    monkeypatch.setenv("MONITOR_LOCK", str(tmp_path / "monitor.lock"))
    run(_make_old_pending(ids["bad"], 1))

    assert run(amain()) == 0

    line = read_last_line(log)
    assert line["ok"] is True
    assert line["alert"] is False


def test_monitor_db_down_writes_ok_false(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "monitor.log"
    monkeypatch.setenv("MONITOR_LOG", str(log))
    monkeypatch.setenv("MONITOR_LOCK", str(tmp_path / "monitor.lock"))
    monkeypatch.setenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:59999/hw")

    assert run(amain()) == 0

    line = read_last_line(log)
    assert line["ok"] is False
    assert "error" in line


def test_monitor_second_instance_exits_immediately(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "monitor.log"
    lock_path = tmp_path / "monitor.lock"
    monkeypatch.setenv("MONITOR_LOG", str(log))
    monkeypatch.setenv("MONITOR_LOCK", str(lock_path))
    held = open(lock_path, "w")  # noqa: SIM115
    fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        assert run(amain()) == 0
    finally:
        fcntl.flock(held.fileno(), fcntl.LOCK_UN)
        held.close()

    assert not log.exists()


def test_collect_returns_expected_keys(ids: dict) -> None:
    metrics = run(monitor.collect())

    assert set(metrics) == {
        "pending",
        "oldest_pending_s",
        "outbox_pending",
        "oldest_outbox_s",
        "failed_last_hour",
        "alert",
    }
