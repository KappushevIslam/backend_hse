import json

import asyncpg
import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.outbox import OutboxRepository
from helpers import DSN, reseed, run

pytestmark = pytest.mark.integration


@pytest.fixture()
def ids() -> dict[str, int]:
    return run(reseed())


@pytest.fixture()
def client():
    with TestClient(app) as test_client:
        yield test_client


async def _counts() -> tuple[int, int]:
    conn = await asyncpg.connect(DSN)
    try:
        tasks = await conn.fetchval("SELECT count(*) FROM moderation_results")
        events = await conn.fetchval("SELECT count(*) FROM outbox")
        return int(tasks), int(events)
    finally:
        await conn.close()


async def _unpublished() -> list[dict]:
    conn = await asyncpg.connect(DSN)
    try:
        return [dict(r) for r in await conn.fetch("SELECT * FROM outbox")]
    finally:
        await conn.close()


def test_async_predict_creates_task_and_outbox(client: TestClient, ids: dict) -> None:
    response = client.post("/async_predict", json={"item_id": ids["bad"]})

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "pending"
    assert isinstance(body["task_id"], int)
    assert set(body) == {"task_id", "status"}

    tasks, events = run(_counts())
    assert tasks == 1
    assert events == 1
    rows = run(_unpublished())
    assert rows[0]["topic"] == "moderation.requests"
    assert rows[0]["key"] == str(ids["bad"])
    assert rows[0]["published_at"] is None
    payload = json.loads(rows[0]["payload"])
    assert payload["task_id"] == body["task_id"]
    assert payload["item_id"] == ids["bad"]
    assert "event_id" in payload and "created_at" in payload


def test_async_predict_404_for_missing_item(client: TestClient, ids: dict) -> None:
    response = client.post("/async_predict", json={"item_id": 999999})

    assert response.status_code == 404
    assert response.json() == {"detail": "Объявление не найдено"}
    assert run(_counts()) == (0, 0)


@pytest.mark.parametrize("bad_body", [{"item_id": -1}, {"item_id": "abc"}, {}])
def test_async_predict_400_for_invalid_input(
    client: TestClient, ids: dict, bad_body: dict
) -> None:
    response = client.post("/async_predict", json=bad_body)

    assert response.status_code == 400


def test_moderation_result_pending(client: TestClient, ids: dict) -> None:
    created = client.post("/async_predict", json={"item_id": ids["bad"]}).json()

    response = client.get(f"/moderation_result/{created['task_id']}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": created["task_id"],
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }


async def _settle(task_id: int, ok: bool) -> None:
    conn = await asyncpg.connect(DSN)
    try:
        tasks = ModerationTaskRepository(conn)
        if ok:
            await tasks.complete(task_id, True)
        else:
            await tasks.fail(task_id, "Модель недоступна")
    finally:
        await conn.close()


def test_moderation_result_completed(client: TestClient, ids: dict) -> None:
    task_id = client.post("/async_predict", json={"item_id": ids["bad"]}).json()["task_id"]
    run(_settle(task_id, True))

    response = client.get(f"/moderation_result/{task_id}")

    assert response.json()["status"] == "completed"
    assert response.json()["is_violation"] is True
    assert response.json()["error_message"] is None


def test_moderation_result_failed(client: TestClient, ids: dict) -> None:
    task_id = client.post("/async_predict", json={"item_id": ids["bad"]}).json()["task_id"]
    run(_settle(task_id, False))

    response = client.get(f"/moderation_result/{task_id}")

    assert response.json()["status"] == "failed"
    assert response.json()["is_violation"] is None
    assert response.json()["error_message"] == "Модель недоступна"


def test_moderation_result_404_for_missing_task(client: TestClient, ids: dict) -> None:
    response = client.get("/moderation_result/999999")

    assert response.status_code == 404
    assert response.json() == {"detail": "Задача не найдена"}


@pytest.mark.parametrize("bad_id", ["-1", "abc"])
def test_moderation_result_400_for_invalid_id(
    client: TestClient, ids: dict, bad_id: str
) -> None:
    response = client.get(f"/moderation_result/{bad_id}")

    assert response.status_code == 400


def test_outbox_failure_rolls_back_task(
    client: TestClient, ids: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken_insert(self, topic, key, payload, event_id) -> None:
        raise RuntimeError("outbox недоступна")

    monkeypatch.setattr(OutboxRepository, "insert", broken_insert)

    response = client.post("/async_predict", json={"item_id": ids["bad"]})

    assert response.status_code == 500
    assert run(_counts()) == (0, 0)


def test_simple_predict_writes_audit_log(
    client: TestClient, ids: dict, tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "audit.jsonl"
    monkeypatch.setenv("PREDICTIONS_LOG", str(log))

    response = client.post("/simple_predict", json={"item_id": ids["bad"]})

    assert response.status_code == 200
    record = json.loads(log.read_text(encoding="utf-8").strip().splitlines()[-1])
    assert record["handle"] == "simple_predict"
    assert record["item_id"] == ids["bad"]
    assert record["is_violation"] is True
    assert "ts" in record


def test_predict_writes_audit_log(
    client: TestClient, ids: dict, tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "audit.jsonl"
    monkeypatch.setenv("PREDICTIONS_LOG", str(log))

    response = client.post(
        "/predict",
        json={
            "seller_id": 1,
            "is_verified_seller": False,
            "item_id": 10,
            "name": "Ноутбук",
            "description": "Без фото",
            "category": 3,
            "images_qty": 0,
        },
    )

    assert response.status_code == 200
    record = json.loads(log.read_text(encoding="utf-8").strip().splitlines()[-1])
    assert record["handle"] == "predict"
    assert record["is_violation"] is True
