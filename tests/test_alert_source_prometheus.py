"""The Prometheus alert source (spec 015): fired with its first time, not fired only when the evidence
series was collected, and "cannot tell" otherwise -- never "not alerted" by default."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from resilience_tests.control.profile import load_profile
from resilience_tests.observability import alerts
from resilience_tests.observability.http_client import HttpError

PROFILE = load_profile("e2-u22-3")
PROM = type(PROFILE).model_validate({**PROFILE.model_dump(), "alerting": {"source": "prometheus"}})


def answer(monkeypatch: pytest.MonkeyPatch, by_metric: dict[str, Any]) -> list[str]:
    asked: list[str] = []

    async def fake(method: str, url: str, **kw: Any) -> Any:
        asked.append(url)
        for metric, result in by_metric.items():
            if metric in url:
                if isinstance(result, Exception):
                    raise result
                return {"status": "success", "data": {"resultType": "matrix", "result": result}}
        return {"status": "success", "data": {"result": []}}
    monkeypatch.setattr(alerts, "request_json", fake)
    return asked


def fired(**kw: Any) -> dict[str, Any]:
    src = alerts.alert_source_for(PROM)
    assert isinstance(src, alerts.PrometheusAlertSource)
    return asyncio.run(src.fired("DatabaseCPUThrottled", 1000.0, 1500.0))


def test_fired_with_the_first_firing_time(monkeypatch: pytest.MonkeyPatch) -> None:
    asked = answer(monkeypatch, {"ALERTS": [{"metric": {}, "values": [[1031, "1"], [1017, "1"]]}]})
    out = fired()
    assert out["fired"] is True and out["first_firing_wall_s"] == 1017.0
    assert "env%3D%22e2-u22-3%22" in asked[0] and "step=1" in asked[0]


def test_not_fired_only_when_the_counter_was_collected(monkeypatch: pytest.MonkeyPatch) -> None:
    answer(monkeypatch, {"db_cgroup_cpu_throttled_periods_total": [{"metric": {}, "values": [[1001, "0"]]}]})
    assert fired()["fired"] is False


def test_no_counter_samples_means_cannot_tell(monkeypatch: pytest.MonkeyPatch) -> None:
    answer(monkeypatch, {})
    out = fired()
    assert out["fired"] is None and "not collected" in out["note"]


def test_prometheus_unreachable_means_cannot_tell(monkeypatch: pytest.MonkeyPatch) -> None:
    answer(monkeypatch, {"ALERTS": HttpError("GET http://localhost:9090/api/v1/query_range: URLError")})
    out = fired()
    assert out["fired"] is None and "could not be asked" in out["note"]
