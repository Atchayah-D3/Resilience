"""Did monitoring raise an alert? (Framework §10.6: "exposed and alerted", "WAL stall alerted",
"detected and alerted as degradation"; Framework §10.7 NL-M-05.)

The harness's own probes show that a condition existed; whether anyone was TOLD is a question
for the monitoring system, so it is asked there. The environment profile names the source
(`alerting.source`). One AlertSource interface, one class per monitoring system, chosen by
name like the fault drivers -- so a scenario never names a monitoring product.

Built: `none` (answers "cannot tell", reported as NOT_MEASURED with the reason) and `prometheus`
(the harness host's own Prometheus, whose alert rules are in infra/monitoring/prometheus-rules/;
spec 015, NL-N-E01's throttling alert). Note: docs/infra-requirements.md asks for host alerting to be
suppressed on the lab hosts, so a source must be one the harness's own rules feed, not the
suppressed one.
"""

from __future__ import annotations

import urllib.parse
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, ClassVar

from resilience_tests.observability.http_client import HttpError, request_json

if TYPE_CHECKING:
    from resilience_tests.control.profile import EnvProfile


class AlertSource(ABC):
    name: ClassVar[str]

    def __init__(self, profile: EnvProfile) -> None:
        self.profile = profile

    @abstractmethod
    async def fired(self, alert: str, since_wall_s: float, until_wall_s: float) -> dict[str, Any]:
        """Whether `alert` fired between the two wall-clock times: {"fired": True/False/None,
        "note": ...}. None means this source cannot tell -- reported as not measured, never as
        "no alert"."""


class NoAlertSource(AlertSource):
    name = "none"

    async def fired(self, alert: str, since_wall_s: float, until_wall_s: float) -> dict[str, Any]:
        return {"fired": None, "note": f"no alert source is connected to the harness (profile "
                                       f"{self.profile.name!r} alerting.source: none), so whether "
                                       f"{alert!r} was alerted cannot be observed"}


# The series each alert is computed from: "not fired" is only answered when that series has samples in
# the window, so a collector that was never installed reads as "cannot tell", never as "no alert".
ALERT_SERIES = {"DatabaseCPUThrottled": "db_cgroup_cpu_throttled_periods_total"}
QUERY_STEP_S = 1
QUERY_TIMEOUT_S = 10.0


class PrometheusAlertSource(AlertSource):
    """The harness host's Prometheus (observability.prometheus_url): the alert's firing samples, read
    back with query_range over the window, for this environment's targets (label env)."""

    name = "prometheus"

    async def _range(self, query: str, since_wall_s: float, until_wall_s: float) -> list[dict[str, Any]]:
        assert self.profile.observability is not None
        params = urllib.parse.urlencode({"query": query, "start": f"{since_wall_s:.3f}", "end": f"{until_wall_s:.3f}",
                                         "step": f"{QUERY_STEP_S}"})
        url = f"{self.profile.observability.prometheus_url.rstrip('/')}/api/v1/query_range?{params}"
        answer = await request_json("GET", url, timeout_s=QUERY_TIMEOUT_S)
        if not isinstance(answer, dict) or answer.get("status") != "success":
            raise HttpError(f"Prometheus answered {str(answer)[:200]}")
        return list((answer.get("data") or {}).get("result") or [])

    async def fired(self, alert: str, since_wall_s: float, until_wall_s: float) -> dict[str, Any]:
        if self.profile.observability is None:
            return {"fired": None, "note": f"profile {self.profile.name!r} has no observability section"}
        env = self.profile.name.replace('"', "")
        try:
            firing = await self._range(f'ALERTS{{alertname="{alert}",alertstate="firing",env="{env}"}}',
                                       since_wall_s, until_wall_s)
            times = sorted(float(t) for series in firing for t, _v in series.get("values") or [])
            if times:
                return {"fired": True, "first_firing_wall_s": times[0],
                        "note": f"{alert} firing from {times[0]:.0f} (Prometheus)"}
            series = ALERT_SERIES.get(alert)
            if series is None:
                return {"fired": None, "note": f"no evidence series is known for {alert!r}, so 'not fired' "
                                               "cannot be told from 'not collected'"}
            seen = await self._range(f'{series}{{env="{env}"}}', since_wall_s, until_wall_s)
            if not any(s.get("values") for s in seen):
                return {"fired": None, "note": f"Prometheus has no {series} samples for env {env!r} in the window: "
                                               "the throttling counters are not collected (infra/monitoring/README.md)"}
            return {"fired": False, "note": f"{series} was collected but {alert} never fired in the window"}
        except HttpError as exc:
            return {"fired": None, "note": f"Prometheus could not be asked: {exc}"[:300]}


_SOURCES: dict[str, type[AlertSource]] = {NoAlertSource.name: NoAlertSource,
                                          PrometheusAlertSource.name: PrometheusAlertSource}


def alert_source_for(profile: EnvProfile) -> AlertSource:
    return _SOURCES[profile.alerting.source](profile)
