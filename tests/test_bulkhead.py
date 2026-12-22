import asyncio

import httpx
import pytest

import routers.predict as predict_api
from helpers import run, sample
from main import app

VALID_PAYLOAD = {
    "seller_id": 1,
    "is_verified_seller": True,
    "item_id": 10,
    "name": "Ноутбук",
    "description": "Рабочий",
    "category": 3,
    "images_qty": 0,
}


async def _post_both(monkeypatch: pytest.MonkeyPatch, hold_s: float) -> list[httpx.Response]:
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", "0.05")
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_predict(payload):
        started.set()
        await release.wait()
        return False

    monkeypatch.setattr(predict_api.service, "predict", slow_predict)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        first = asyncio.create_task(client.post("/predict", json=VALID_PAYLOAD))
        await asyncio.wait_for(started.wait(), 1)
        second = await client.post("/predict", json=VALID_PAYLOAD)
        assert sample("model_in_flight") == 1
        release.set()
        first_response = await asyncio.wait_for(first, 1)
    return [first_response, second]


def test_bulkhead_rejects_with_503_and_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    rejected_before = sample("model_rejected_total")
    first, second = run(_post_both(monkeypatch, 0.0))

    assert first.status_code == 200
    assert second.status_code == 503
    assert second.headers["Retry-After"]
    assert sample("model_rejected_total") == rejected_before + 1
    assert sample("model_in_flight") == 0


def test_bulkhead_releases_slot_after_request(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_predict(payload):
        return True

    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", "0.05")
    monkeypatch.setattr(predict_api.service, "predict", fake_predict)

    async def call_twice():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return [await client.post("/predict", json=VALID_PAYLOAD) for _ in range(2)]

    responses = run(call_twice())
    assert [r.status_code for r in responses] == [200, 200]
    assert all(r.json() is True for r in responses)
    assert sample("model_in_flight") == 0
