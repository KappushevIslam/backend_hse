from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from jobs import cleanup as cleanup_job
from jobs.cleanup import CleanupResult, cleanup
from helpers import DSN, reseed, run

pytestmark = pytest.mark.integration


@pytest.fixture()
def ids() -> dict[str, int]:
    return run(reseed())


async def _insert_outbox(
    conn: asyncpg.Connection,
    event_id: str,
    created_at: datetime,
    published_at: datetime | None,
) -> None:
    await conn.execute(
        "INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)"
        " VALUES ($1, 'moderation.requests', $2, '{}'::jsonb, $3, $4)",
        event_id,
        event_id,
        created_at,
        published_at,
    )


async def _seed_rows() -> None:
    now = datetime.now(timezone.utc)
    conn = await asyncpg.connect(DSN)
    try:
        await _insert_outbox(
            conn, "old-published", now - timedelta(hours=48), now - timedelta(hours=48)
        )
        await _insert_outbox(conn, "old-unpublished", now - timedelta(hours=48), None)
        await _insert_outbox(
            conn, "fresh-published", now, now - timedelta(hours=1)
        )
        await conn.execute(
            "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, $2)",
            "old-processed",
            now - timedelta(hours=48),
        )
        await conn.execute(
            "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, $2)",
            "fresh-processed",
            now - timedelta(hours=1),
        )
    finally:
        await conn.close()


async def _run_cleanup() -> CleanupResult:
    conn = await asyncpg.connect(DSN)
    try:
        return await cleanup(conn)
    finally:
        await conn.close()


async def _remaining_event_ids() -> tuple[set[str], set[str]]:
    conn = await asyncpg.connect(DSN)
    try:
        outbox_ids = {
            row["event_id"] for row in await conn.fetch("SELECT event_id FROM outbox")
        }
        processed_ids = {
            row["event_id"]
            for row in await conn.fetch("SELECT event_id FROM processed_events")
        }
        return outbox_ids, processed_ids
    finally:
        await conn.close()


async def _run_cleanup_under_held_lock() -> CleanupResult:
    holder = await asyncpg.connect(DSN)
    second = await asyncpg.connect(DSN)
    try:
        assert await cleanup_job.try_acquire_lock(holder) is True
        return await cleanup(second)
    finally:
        await cleanup_job.release_lock(holder)
        await holder.close()
        await second.close()


def test_cleanup_deletes_old_published_and_processed_rows(ids: dict) -> None:
    run(_seed_rows())

    result = run(_run_cleanup())

    assert result == {
        "skipped": False,
        "outbox_deleted": 1,
        "processed_events_deleted": 1,
    }
    outbox_ids, processed_ids = run(_remaining_event_ids())
    assert outbox_ids == {"old-unpublished", "fresh-published"}
    assert processed_ids == {"fresh-processed"}


def test_cleanup_skips_when_advisory_lock_is_held(ids: dict) -> None:
    run(_seed_rows())

    result = run(_run_cleanup_under_held_lock())

    assert result == {
        "skipped": True,
        "outbox_deleted": 0,
        "processed_events_deleted": 0,
    }
    outbox_ids, processed_ids = run(_remaining_event_ids())
    assert outbox_ids == {"old-published", "old-unpublished", "fresh-published"}
    assert processed_ids == {"old-processed", "fresh-processed"}
