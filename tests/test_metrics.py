import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from helpers import sample
from main import app
from observability.middleware import PrometheusMiddleware
from repositories.predictions import PredictionRepository
from services import moderation as moderation_module

VALID_PAYLOAD = {
    "seller_id": 1,
    "is_verified_seller": False,
    "item_id": 1,
    "name": "Ноутбук",
    "description": "Без фото",
    "category": 3,
    "images_qty": 0,
}


def _mini_app() -> FastAPI:
    mini = FastAPI()
    mini.add_middleware(PrometheusMiddleware)

    @mini.get("/moderation_result/{task_id}")
    async def result(task_id: int) -> dict[str, int]:
        return {"task_id": task_id}

    @mini.get("/boom")
    async def boom() -> None:
        raise RuntimeError("boom")

    @mini.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "alive"}

    return mini


def test_middleware_uses_route_template_for_path() -> None:
    client = TestClient(_mini_app())
    before = sample("http_requests_total", {"method": "GET", "path": "/moderation_result/{task_id}", "status": "200"})
    assert client.get("/moderation_result/1").status_code == 200
    assert client.get("/moderation_result/2").status_code == 200
    after = sample("http_requests_total", {"method": "GET", "path": "/moderation_result/{task_id}", "status": "200"})
    assert after - before == 2
    assert REGISTRY.get_sample_value(
        "http_requests_total", {"method": "GET", "path": "/moderation_result/1", "status": "200"}
    ) is None


def test_middleware_unknown_route_is_unmatched() -> None:
    client = TestClient(_mini_app())
    before = sample("http_requests_total", {"method": "GET", "path": "unmatched", "status": "404"})
    assert client.get("/unknown/path").status_code == 404
    after = sample("http_requests_total", {"method": "GET", "path": "unmatched", "status": "404"})
    assert after - before == 1


def test_middleware_exception_counts_500_and_releases_in_flight() -> None:
    client = TestClient(_mini_app(), raise_server_exceptions=False)
    before_500 = sample("http_requests_total", {"method": "GET", "path": "/boom", "status": "500"})
    before_gauge = sample("http_in_flight_requests")
    assert client.get("/boom").status_code == 500
    assert sample("http_requests_total", {"method": "GET", "path": "/boom", "status": "500"}) - before_500 == 1
    assert sample("http_in_flight_requests") == pytest.approx(before_gauge)


def test_successful_duration_histogram_counts_only_2xx() -> None:
    client = TestClient(_mini_app(), raise_server_exceptions=False)
    ok_before = sample(
        "http_successful_request_duration_seconds_count",
        {"method": "GET", "path": "/moderation_result/{task_id}"},
    )
    assert client.get("/moderation_result/1").status_code == 200
    assert sample(
        "http_successful_request_duration_seconds_count",
        {"method": "GET", "path": "/moderation_result/{task_id}"},
    ) - ok_before == 1
    assert client.get("/boom").status_code == 500
    assert REGISTRY.get_sample_value(
        "http_successful_request_duration_seconds_count",
        {"method": "GET", "path": "/boom"},
    ) is None


def test_middleware_skips_health() -> None:
    client = TestClient(_mini_app())
    assert client.get("/health/live").status_code == 200
    assert REGISTRY.get_sample_value(
        "http_requests_total", {"method": "GET", "path": "/health/live", "status": "200"}
    ) is None


def test_metrics_endpoint_returns_prometheus_text() -> None:
    client = TestClient(app)
    assert client.get("/").status_code == 200
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "http_requests_total" in response.text


def test_model_timeout_returns_503(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(moderation_module, "model_think_time", lambda: 1.0)
    monkeypatch.setenv("MODEL_TIMEOUT_S", "0.05")
    client = TestClient(app)
    before = sample("model_predictions_total", {"result": "timeout"})
    response = client.post("/predict", json=VALID_PAYLOAD)
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", {"result": "timeout"}) - before == 1


def test_model_error_returns_503(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(moderation_module, "model_think_time", lambda: 0.0)
    monkeypatch.setenv("MODEL_FAILURE_RATE", "1")
    monkeypatch.setenv("MODEL_TIMEOUT_S", "1")
    client = TestClient(app)
    before = sample("model_predictions_total", {"result": "error"})
    response = client.post("/predict", json=VALID_PAYLOAD)
    assert response.status_code == 503
    assert sample("model_predictions_total", {"result": "error"}) - before == 1


class BrokenCache:
    async def get_prediction(self, item_id: int) -> None:
        raise ConnectionError("redis down")

    async def set_prediction(self, item_id: int, value: bool) -> None:
        raise ConnectionError("redis down")

    async def delete_prediction(self, item_id: int) -> None:
        raise ConnectionError("redis down")


async def test_prediction_repository_swallows_redis_error() -> None:
    repo = PredictionRepository(BrokenCache())
    before = sample("cache_requests_total", {"result": "error"})
    assert await repo.get(1) is None
    await repo.set(1, True)
    await repo.delete(1)
    assert sample("cache_requests_total", {"result": "error"}) - before == 3
