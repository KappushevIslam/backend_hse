import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

import main as main_module
import routers.predict as predict_api
from conftest import MemoryCache
from main import app


class BrokenPingCache(MemoryCache):
    async def ping(self) -> None:
        raise ConnectionError("redis down")


def test_health_live_always_200() -> None:
    client = TestClient(app)
    response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "alive"}
    assert REGISTRY.get_sample_value(
        "http_requests_total", {"method": "GET", "path": "/health/live", "status": "200"}
    ) is None


@pytest.mark.integration
@pytest.mark.parametrize(
    ("scenario", "expected_code", "expected_status", "unavailable"),
    [
        ("ready", 200, "ready", None),
        ("db_down", 503, "not_ready", "postgres"),
        ("redis_down", 200, "degraded", "redis"),
    ],
)
def test_health_ready(
    scenario: str,
    expected_code: int,
    expected_status: str,
    unavailable: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with TestClient(app) as client:
        if scenario == "db_down":
            async def broken_pool():
                raise ConnectionError("postgres down")

            monkeypatch.setattr(main_module, "get_pool", broken_pool)
        elif scenario == "redis_down":
            monkeypatch.setattr(predict_api, "cache", BrokenPingCache())

        response = client.get("/health/ready")

    assert response.status_code == expected_code
    body = response.json()
    assert body["status"] == expected_status
    if unavailable is not None:
        assert body["dependencies"][unavailable] == "unavailable"
        other = "redis" if unavailable == "postgres" else "postgres"
        assert body["dependencies"][other] == "ok"
    else:
        assert body["dependencies"] == {"postgres": "ok", "redis": "ok"}
