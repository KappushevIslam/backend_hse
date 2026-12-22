import asyncio
import json
import signal
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from jobs import moderation_worker as worker
from jobs import outbox_relay as relay


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeConn:
    def __init__(self, events: list) -> None:
        self.events = events

    def transaction(self) -> FakeTransaction:
        return FakeTransaction()

    async def fetchrow(self, query: str, *args):
        if query.startswith("INSERT INTO processed_events"):
            return {"event_id": args[0]}
        return {
            "item_id": 1,
            "seller_id": 1,
            "is_verified_seller": False,
            "name": "item",
            "description": "desc",
            "category": 1,
            "images_qty": 0,
        }

    async def fetchval(self, query: str, *args):
        return datetime.now(timezone.utc)

    async def execute(self, query: str, *args) -> None:
        return None


class FakePool:
    def __init__(self, conn: FakeConn, events: list) -> None:
        self.conn = conn
        self.events = events
        self.acquires = 0

    def acquire(self, timeout: float | None = None):
        pool = self

        class Acquire:
            async def __aenter__(self):
                pool.acquires += 1
                pool.events.append("pool.acquire")
                return pool.conn

            async def __aexit__(self, *args):
                pool.events.append("pool.release")
                return False

        return Acquire()


class FakeProducer:
    def __init__(self, events: list) -> None:
        self.events = events
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True
        self.events.append("producer.start")

    async def stop(self) -> None:
        self.stopped = True
        self.events.append("producer.stop")

    async def send_and_wait(self, *args, **kwargs) -> None:
        self.events.append("producer.send")


class FakeConsumer:
    def __init__(self, events: list, messages: list) -> None:
        self.events = events
        self.messages = list(messages)
        self.commits = 0
        self.polls = 0
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True
        self.events.append("consumer.start")

    async def stop(self) -> None:
        self.stopped = True
        self.events.append("consumer.stop")

    async def commit(self) -> None:
        self.commits += 1
        self.events.append("consumer.commit")

    async def getmany(self, timeout_ms: int = 0, max_records: int | None = None) -> dict:
        self.polls += 1
        self.events.append("consumer.getmany")
        if self.messages:
            return {"tp": [self.messages.pop(0)]}
        await asyncio.sleep(0.01)
        return {}


def make_msg() -> SimpleNamespace:
    payload = {"event_id": "e1", "task_id": 1, "item_id": 1}
    return SimpleNamespace(
        topic="moderation.requests",
        partition=0,
        offset=1,
        key=b"1",
        value=json.dumps(payload).encode("utf-8"),
        headers=[],
    )


async def test_worker_finishes_inflight_message_and_commits_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list = []
    stop_event = asyncio.Event()
    pool = FakePool(FakeConn(events), events)
    producer = FakeProducer(events)
    consumer = FakeConsumer(events, [make_msg()])

    async def fake_get_pool():
        return pool

    async def fake_close_pool() -> None:
        events.append("close_pool")

    async def fake_predict(data: dict) -> bool:
        events.append("predict")
        stop_event.set()
        return True

    monkeypatch.setattr(worker, "get_pool", fake_get_pool)
    monkeypatch.setattr(worker, "close_pool", fake_close_pool)
    monkeypatch.setattr(worker, "create_producer", lambda: producer)
    monkeypatch.setattr(worker, "create_consumer", lambda topic, group: consumer)
    monkeypatch.setattr(worker, "default_predict", fake_predict)

    await worker.run_worker(stop_event)

    assert consumer.commits == 1
    assert consumer.polls == 1
    assert pool.acquires == 1
    assert consumer.stopped is True
    assert producer.stopped is True
    assert events.index("predict") < events.index("consumer.commit")
    assert events.index("consumer.commit") < events.index("consumer.stop")
    assert events.index("consumer.commit") < events.index("producer.stop")
    assert events.index("consumer.commit") < events.index("close_pool")


async def test_worker_idle_exits_promptly_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list = []
    stop_event = asyncio.Event()
    pool = FakePool(FakeConn(events), events)
    producer = FakeProducer(events)
    consumer = FakeConsumer(events, [])

    async def fake_get_pool():
        return pool

    async def fake_close_pool() -> None:
        events.append("close_pool")

    monkeypatch.setattr(worker, "get_pool", fake_get_pool)
    monkeypatch.setattr(worker, "close_pool", fake_close_pool)
    monkeypatch.setattr(worker, "create_producer", lambda: producer)
    monkeypatch.setattr(worker, "create_consumer", lambda topic, group: consumer)

    async def trigger_stop() -> None:
        await asyncio.sleep(0.05)
        stop_event.set()

    trigger = asyncio.create_task(trigger_stop())
    started = asyncio.get_running_loop().time()
    await asyncio.wait_for(worker.run_worker(stop_event), timeout=1.0)
    elapsed = asyncio.get_running_loop().time() - started
    await trigger

    assert elapsed < 0.5
    assert consumer.polls >= 1
    assert consumer.stopped is True
    assert producer.stopped is True
    assert "close_pool" in events


class RelayFakeConn:
    def __init__(self, events: list) -> None:
        self.events = events
        self.closed = False

    def transaction(self) -> FakeTransaction:
        return FakeTransaction()

    async def close(self) -> None:
        self.closed = True
        self.events.append("conn.close")


class FakeOutboxRepository:
    def __init__(self, conn: RelayFakeConn) -> None:
        self.conn = conn

    async def select_unpublished(self, limit: int) -> list[dict]:
        self.conn.events.append("select_unpublished")
        return [
            {
                "id": 1,
                "event_id": "e1",
                "topic": "moderation.requests",
                "key": "1",
                "payload": {"event_id": "e1"},
                "trace_id": None,
            },
            {
                "id": 2,
                "event_id": "e2",
                "topic": "moderation.requests",
                "key": "2",
                "payload": {"event_id": "e2"},
                "trace_id": "trace-2",
            },
        ]

    async def mark_published(self, ids: list[int]) -> None:
        self.conn.events.append(("mark_published", list(ids)))


class RelayFakeProducer:
    def __init__(self, events: list, stop_event: asyncio.Event) -> None:
        self.events = events
        self.stop_event = stop_event
        self.sent: list[tuple] = []
        self.stopped = False

    async def start(self) -> None:
        self.events.append("producer.start")

    async def stop(self) -> None:
        self.stopped = True
        self.events.append("producer.stop")

    async def send_and_wait(
        self, topic: str, key=None, value=None, headers=None
    ) -> None:
        self.sent.append((topic, key, value, headers))
        self.events.append("producer.send")
        if len(self.sent) == 1:
            self.stop_event.set()


async def test_relay_finishes_current_batch_and_closes_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list = []
    stop_event = asyncio.Event()
    conn = RelayFakeConn(events)
    producer = RelayFakeProducer(events, stop_event)

    async def fake_connect(dsn: str) -> RelayFakeConn:
        return conn

    async def fake_refresh() -> None:
        events.append("refresh")

    monkeypatch.setattr(relay, "asyncpg", SimpleNamespace(connect=fake_connect))
    monkeypatch.setattr(relay, "OutboxRepository", FakeOutboxRepository)
    monkeypatch.setattr(relay, "refresh_outbox_metrics", fake_refresh)
    monkeypatch.setattr(relay, "create_producer", lambda: producer)

    await asyncio.wait_for(relay.run_relay(stop_event), timeout=1.0)

    assert len(producer.sent) == 2
    assert conn.closed is True
    assert producer.stopped is True
    assert events.count("select_unpublished") == 1
    assert ("mark_published", [1, 2]) in events
    assert events.index("conn.close") < events.index("producer.stop")


async def test_relay_idle_exits_promptly_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list = []
    stop_event = asyncio.Event()
    producer = RelayFakeProducer(events, stop_event)
    calls = 0

    async def fake_refresh() -> None:
        events.append("refresh")

    async def fake_publish_batch(producer, limit=100) -> int:
        nonlocal calls
        calls += 1
        events.append("publish_batch")
        return 0

    monkeypatch.setattr(relay, "refresh_outbox_metrics", fake_refresh)
    monkeypatch.setattr(relay, "publish_batch", fake_publish_batch)
    monkeypatch.setattr(relay, "create_producer", lambda: producer)

    async def trigger_stop() -> None:
        await asyncio.sleep(0.05)
        stop_event.set()

    trigger = asyncio.create_task(trigger_stop())
    started = asyncio.get_running_loop().time()
    await asyncio.wait_for(relay.run_relay(stop_event), timeout=1.0)
    elapsed = asyncio.get_running_loop().time() - started
    await trigger

    assert elapsed < 0.5
    assert calls == 1
    assert producer.stopped is True


@pytest.mark.parametrize("module", [worker, relay])
async def test_install_signal_handlers_registers_sigterm_and_sigint(module) -> None:
    class FakeLoop:
        def __init__(self) -> None:
            self.handlers: dict[int, object] = {}

        def add_signal_handler(self, sig: int, callback) -> None:
            self.handlers[sig] = callback

    stop_event = asyncio.Event()
    loop = FakeLoop()

    module._install_signal_handlers(loop, stop_event)

    assert set(loop.handlers) == {signal.SIGTERM, signal.SIGINT}
    loop.handlers[signal.SIGTERM]()
    assert stop_event.is_set() is True


async def test_worker_retries_when_db_unavailable_on_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list = []
    stop_event = asyncio.Event()
    pool = FakePool(FakeConn(events), events)
    producer = FakeProducer(events)
    consumer = FakeConsumer(events, [])
    attempts = 0

    async def flaky_get_pool():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("БД недоступна")
        return pool

    async def fake_close_pool() -> None:
        events.append("close_pool")

    monkeypatch.setattr(worker, "RECONNECT_INTERVAL_S", 0.01)
    monkeypatch.setattr(worker, "get_pool", flaky_get_pool)
    monkeypatch.setattr(worker, "close_pool", fake_close_pool)
    monkeypatch.setattr(worker, "create_producer", lambda: producer)
    monkeypatch.setattr(worker, "create_consumer", lambda topic, group: consumer)

    async def trigger_stop() -> None:
        await asyncio.sleep(0.05)
        stop_event.set()

    trigger = asyncio.create_task(trigger_stop())
    await asyncio.wait_for(worker.run_worker(stop_event), timeout=1.0)
    await trigger

    assert attempts >= 2
    assert producer.started is True
    assert consumer.started is True
    assert events.count("close_pool") == 1


async def test_relay_retries_when_db_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list = []
    stop_event = asyncio.Event()
    producers: list[FakeProducer] = []
    calls = 0

    def make_producer() -> FakeProducer:
        producer = FakeProducer(events)
        producers.append(producer)
        return producer

    async def flaky_refresh() -> None:
        nonlocal calls
        calls += 1
        events.append("refresh")
        if calls == 1:
            raise OSError("БД недоступна")
        stop_event.set()

    monkeypatch.setattr(relay, "RECONNECT_INTERVAL_S", 0.01)
    monkeypatch.setattr(relay, "refresh_outbox_metrics", flaky_refresh)
    monkeypatch.setattr(relay, "create_producer", make_producer)

    await asyncio.wait_for(relay.run_relay(stop_event), timeout=1.0)

    assert calls >= 2
    assert len(producers) >= 2
    assert all(producer.stopped for producer in producers)
