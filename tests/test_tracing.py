import json
from datetime import datetime, timezone
from types import SimpleNamespace

from fastapi.testclient import TestClient

import jobs.moderation_worker as worker
from helpers import run
from main import app


def test_request_id_header_generated_and_echoed() -> None:
    client = TestClient(app)
    generated = client.get("/health/live")
    assert generated.headers["X-Request-ID"]

    echoed = client.get("/health/live", headers={"X-Request-ID": "trace-api-1"})
    assert echoed.headers["X-Request-ID"] == "trace-api-1"


def test_api_logs_are_json_with_trace_id(capsys) -> None:
    client = TestClient(app)
    client.get("/health/live", headers={"X-Request-ID": "trace-log-1"})

    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith("{")]
    records = [json.loads(line) for line in lines]
    matched = [r for r in records if r.get("trace_id") == "trace-log-1"]
    assert matched
    assert all("trace_id" in r and "service" in r for r in records)


def test_worker_logs_json_with_trace_id_from_kafka_header(monkeypatch, capsys) -> None:
    class Tx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class Conn:
        def transaction(self):
            return Tx()

        async def fetchrow(self, *args):
            return {"event_id": "e-1"}

        async def fetchval(self, *args):
            return datetime.now(timezone.utc)

    class ItemRepo:
        def __init__(self, conn):
            pass

        async def get_for_prediction(self, item_id):
            return {"item_id": item_id}

    class TaskRepo:
        def __init__(self, conn):
            pass

        async def complete(self, task_id, result):
            return None

        async def fail(self, task_id, error):
            return None

    async def answer(data):
        return True

    monkeypatch.setattr(worker, "ItemRepository", ItemRepo)
    monkeypatch.setattr(worker, "ModerationTaskRepository", TaskRepo)
    monkeypatch.setattr(worker, "ModerationService", lambda: SimpleNamespace(predict=answer))

    class Consumer:
        async def commit(self):
            return None

    msg = SimpleNamespace(
        value=json.dumps({"event_id": "e-1", "task_id": 1, "item_id": 2}).encode(),
        headers=[(b"trace_id", b"trace-worker-1")],
    )
    run(worker.process_message(Conn(), None, Consumer(), msg, answer))

    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith("{")]
    records = [json.loads(line) for line in lines]
    matched = [r for r in records if r.get("trace_id") == "trace-worker-1"]
    assert matched
    assert any("Обработано" in r["message"] for r in matched)
