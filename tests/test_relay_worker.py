import json
from types import SimpleNamespace

import asyncpg
import pytest
from aiokafka.errors import KafkaError

from jobs import moderation_worker as worker
from jobs.moderation_worker import (
    MAX_ATTEMPTS,
    PermanentModerationError,
    TemporaryModerationError,
    backoff_delay,
    handle_with_retry,
    process_message,
    send_to_dlq,
)
from jobs.outbox_relay import BATCH_SIZE, publish_batch
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.outbox import OutboxRepository
from helpers import DSN, reseed, run, sample

pytestmark = pytest.mark.integration


@pytest.fixture()
def ids() -> dict[str, int]:
    return run(reseed())


class FakeProducer:
    """Подмена AIOKafkaProducer: пишет отправленное в список."""

    def __init__(self, fail: Exception | None = None) -> None:
        self.sent: list[dict] = []
        self.fail = fail

    async def send_and_wait(self, topic, key=None, value=None, **kwargs) -> None:
        if self.fail is not None:
            raise self.fail
        self.sent.append({"topic": topic, "key": key, "value": value})


class FakeConsumer:
    """Подмена AIOKafkaConsumer: считает коммиты."""

    def __init__(self) -> None:
        self.commits = 0

    async def commit(self) -> None:
        self.commits += 1


def make_msg(item_id: int, event_id: str = "e1", task_id: int = 1) -> SimpleNamespace:
    payload = {"event_id": event_id, "task_id": task_id, "item_id": item_id}
    return SimpleNamespace(
        topic="moderation.requests",
        partition=0,
        offset=7,
        key=str(item_id).encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
    )


async def _insert_outbox(topic: str, key: str, payload: dict, published: bool) -> None:
    conn = await asyncpg.connect(DSN)
    try:
        await OutboxRepository(conn).insert(topic, key, payload, payload["event_id"])
        if published:
            row_id = await conn.fetchval(
                "SELECT id FROM outbox WHERE event_id = $1", payload["event_id"]
            )
            await OutboxRepository(conn).mark_published([row_id])
    finally:
        await conn.close()


async def _unpublished_count() -> int:
    conn = await asyncpg.connect(DSN)
    try:
        return int(
            await conn.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")
        )
    finally:
        await conn.close()


async def _make_task(item_id: int, event_id: str) -> int:
    conn = await asyncpg.connect(DSN)
    try:
        return await ModerationTaskRepository(conn).create_pending(item_id)
    finally:
        await conn.close()


async def _get_task(task_id: int) -> dict:
    conn = await asyncpg.connect(DSN)
    try:
        row = await ModerationTaskRepository(conn).get_by_id(task_id)
        assert row is not None
        return row
    finally:
        await conn.close()


async def _run_process(
    item_id: int,
    event_id: str,
    predict_fn=None,
    raw: bytes | None = None,
    delete_item: bool = False,
) -> tuple[FakeProducer, FakeConsumer, dict, list[float]]:
    conn = await asyncpg.connect(DSN)
    producer, consumer, delays = FakeProducer(), FakeConsumer(), []

    async def fake_sleep(d: float) -> None:
        delays.append(d)

    try:
        task_id = await ModerationTaskRepository(conn).create_pending(item_id)
        msg = SimpleNamespace(
            topic="moderation.requests",
            partition=0,
            offset=7,
            key=str(item_id).encode("utf-8"),
            value=raw
            if raw is not None
            else json.dumps(
                {"event_id": event_id, "task_id": task_id, "item_id": item_id}
            ).encode("utf-8"),
        )
        if delete_item:
            await conn.execute("DELETE FROM items WHERE id = $1", item_id)
        await process_message(conn, producer, consumer, msg, predict_fn, fake_sleep)
        task = await ModerationTaskRepository(conn).get_by_id(task_id)
        assert task is not None
        return producer, consumer, task, delays
    finally:
        await conn.close()


def test_relay_publishes_unpublished_and_marks_them(ids: dict) -> None:
    run(_insert_outbox("moderation.requests", "1", {"event_id": "a"}, False))
    run(_insert_outbox("moderation.requests", "2", {"event_id": "b"}, False))
    run(_insert_outbox("moderation.requests", "3", {"event_id": "c"}, True))
    producer = FakeProducer()

    published = run(publish_batch(producer, BATCH_SIZE))

    assert published == 2
    assert [s["topic"] for s in producer.sent] == ["moderation.requests"] * 2
    assert producer.sent[0]["key"] == b"1"
    assert json.loads(producer.sent[0]["value"].decode("utf-8")) == {"event_id": "a"}
    assert run(_unpublished_count()) == 0


def test_relay_kafka_failure_keeps_rows_unpublished(ids: dict) -> None:
    run(_insert_outbox("moderation.requests", "1", {"event_id": "a"}, False))
    producer = FakeProducer(fail=KafkaError("брокер недоступен"))

    with pytest.raises(KafkaError):
        run(publish_batch(producer, BATCH_SIZE))

    assert run(_unpublished_count()) == 1


def test_worker_duplicate_event_predicts_once(ids: dict) -> None:
    task_id = run(_make_task(ids["bad"], "dup"))
    calls: list[dict] = []

    def counting_predict(data: dict) -> bool:
        calls.append(data)
        return True

    msg = make_msg(ids["bad"], "dup", task_id)

    async def go() -> FakeConsumer:
        conn = await asyncpg.connect(DSN)
        try:
            consumer = FakeConsumer()
            await process_message(conn, FakeProducer(), consumer, msg, counting_predict)
            await process_message(conn, FakeProducer(), consumer, msg, counting_predict)
            return consumer
        finally:
            await conn.close()

    consumer = run(go())

    assert len(calls) == 1
    assert consumer.commits == 2
    task = run(_get_task(task_id))
    assert task["status"] == "completed"
    assert task["is_violation"] is True


def test_worker_temporary_errors_then_success(ids: dict) -> None:
    attempts = {"n": 0}

    def flaky(data: dict) -> bool:
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise TemporaryModerationError("модель моргнула")
        return False

    producer, consumer, task, delays = run(
        _run_process(ids["good_images"], "flaky", flaky)
    )

    assert attempts["n"] == 3
    assert len(delays) == 2
    assert producer.sent == []
    assert consumer.commits == 1
    assert task["status"] == "completed"
    assert task["is_violation"] is False


def test_worker_permanent_error_goes_to_dlq_without_retry(ids: dict) -> None:
    calls: list[dict] = []

    producer, consumer, task, delays = run(
        _run_process(
            ids["bad"], "gone", lambda d: calls.append(d) or True, delete_item=True
        )
    )

    assert calls == []
    assert delays == []
    assert len(producer.sent) == 1
    body = json.loads(producer.sent[0]["value"].decode("utf-8"))
    assert producer.sent[0]["topic"] == "moderation.requests.dlq"
    assert producer.sent[0]["key"] == str(ids["bad"]).encode("utf-8")
    assert body["error_type"] == "PermanentModerationError"
    assert body["attempts"] == 1
    assert body["source"] == {"topic": "moderation.requests", "partition": 0, "offset": 7}
    assert task["status"] == "failed"
    assert "удалено" in (task["error_message"] or "")
    assert consumer.commits == 1


def test_worker_exhausted_retries_go_to_dlq(ids: dict) -> None:
    calls = {"n": 0}

    def always_down(data: dict) -> bool:
        calls["n"] += 1
        raise TemporaryModerationError("модель лежит")

    producer, consumer, task, delays = run(
        _run_process(ids["bad"], "down", always_down)
    )

    assert calls["n"] == MAX_ATTEMPTS
    assert len(delays) == MAX_ATTEMPTS - 1
    body = json.loads(producer.sent[0]["value"].decode("utf-8"))
    assert body["error_type"] == "TemporaryModerationError"
    assert body["attempts"] == MAX_ATTEMPTS
    assert task["status"] == "failed"
    assert consumer.commits == 1


def test_worker_invalid_message_goes_to_dlq_without_attempts(ids: dict) -> None:
    producer, consumer, task, delays = run(
        _run_process(ids["bad"], "broken", raw=b"not json")
    )

    body = json.loads(producer.sent[0]["value"].decode("utf-8"))
    assert body["error_type"] == "PermanentModerationError"
    assert body["attempts"] == 0
    assert body["original"] == "not json"
    assert consumer.commits == 1


@pytest.mark.parametrize("attempt", [0, 1, 2, 3, 4, 5, 6, 7])
@pytest.mark.parametrize("jitter", [0.0, 1.0])
def test_backoff_delay_grows_with_cap_and_jitter(
    monkeypatch: pytest.MonkeyPatch, attempt: int, jitter: float
) -> None:
    monkeypatch.setattr(worker.random, "uniform", lambda a, b: jitter)

    assert backoff_delay(attempt) == min(0.5 * 2**attempt, 10.0) + jitter


def test_backoff_delay_stays_within_bounds() -> None:
    for attempt in range(8):
        delay = backoff_delay(attempt)
        base = min(0.5 * 2**attempt, 10.0)

        assert base <= delay <= base + 1.0
        assert delay <= 11.0


def test_handle_with_retry_skips_retry_for_permanent(ids: dict) -> None:
    async def go() -> None:
        conn = await asyncpg.connect(DSN)
        try:
            with pytest.raises(PermanentModerationError):
                await handle_with_retry(
                    conn,
                    {"event_id": "x", "task_id": 1, "item_id": 999999},
                    lambda d: True,
                    lambda d: (_ for _ in ()).throw(AssertionError("sleep не должен вызываться")),
                )
        finally:
            await conn.close()

    run(go())


def test_send_to_dlq_keeps_key_and_source() -> None:
    producer = FakeProducer()
    msg = make_msg(42, "e9", 5)

    run(send_to_dlq(producer, msg, PermanentModerationError("плохо"), 1))

    body = json.loads(producer.sent[0]["value"].decode("utf-8"))
    assert producer.sent[0]["key"] == b"42"
    assert body["original"] == {"event_id": "e9", "task_id": 5, "item_id": 42}
    assert body["error"] == "плохо"
    assert body["attempts"] == 1
    assert "failed_at" in body


def test_worker_retries_metric_on_temporary_errors(ids: dict) -> None:
    calls = {"n": 0}

    def flaky(data: dict) -> bool:
        calls["n"] += 1
        if calls["n"] < 3:
            raise TemporaryModerationError("модель тормозит")
        return True

    before_retries = sample("moderation_retries_total")
    before_completed = sample("moderation_messages_total", {"status": "completed"})
    before_e2e = sample("moderation_task_e2e_seconds_count")

    run(_run_process(ids["bad"], "flaky-metric", flaky))

    assert calls["n"] == 3
    assert sample("moderation_retries_total") - before_retries == 2
    assert sample("moderation_messages_total", {"status": "completed"}) - before_completed == 1
    assert sample("moderation_task_e2e_seconds_count") - before_e2e == 1


def test_worker_dlq_metrics_on_exhausted_retries(ids: dict) -> None:
    def always_down(data: dict) -> bool:
        raise TemporaryModerationError("модель лежит")

    before_retries = sample("moderation_retries_total")
    before_dlq = sample("moderation_dlq_total")
    before_failed = sample("moderation_messages_total", {"status": "failed"})

    run(_run_process(ids["bad"], "dlq-metric", always_down))

    assert sample("moderation_retries_total") - before_retries == MAX_ATTEMPTS - 1
    assert sample("moderation_dlq_total") - before_dlq == 1
    assert sample("moderation_messages_total", {"status": "failed"}) - before_failed == 1


def test_worker_dlq_metrics_on_permanent_error(ids: dict) -> None:
    def bad(data: dict) -> bool:
        raise PermanentModerationError("объявление удалено")

    before_retries = sample("moderation_retries_total")
    before_dlq = sample("moderation_dlq_total")

    run(_run_process(ids["bad"], "dlq-perm-metric", bad))

    assert sample("moderation_retries_total") - before_retries == 0
    assert sample("moderation_dlq_total") - before_dlq == 1
