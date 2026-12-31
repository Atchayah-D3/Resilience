"""The resource-limit behaviour's rules (NL-N-E01, spec 015), each failing for its own reason, on a fake
run context and synthetic 1-second samples."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from catalog.schema import ResourceLimit
from resilience_tests.analysis.predicates import NOT_APPLICABLE, NOT_MEASURED
from resilience_tests.control.faults import resource_limit as rl
from resilience_tests.control.faults.base import PhaseAbort
from resilience_tests.observability.event_stream import Event

S = 1_000_000_000  # one second in ns


def ev(t_s: float, source: str, kind: str, **data: Any) -> Event:
    return Event(int(t_s * S), 1.8e9 + t_s, source, kind, data)


def cg(t_s: float, *, usage_s: float, periods: int = 0, throttled: int = 0, frozen_us: int = 0,
       wios: int = 0) -> Event:
    return ev(t_s, rl.SOURCE, "cgroup",
              cpu={"usage_usec": int(usage_s * 1e6), "nr_periods": periods, "nr_throttled": throttled,
                   "throttled_usec": frozen_us},
              io={"253:0": {"rbytes": 0, "wbytes": 0, "rios": 0, "wios": wios}}, host_cpu={"total": 1})


class Ctx:
    """The parts of RunContext the behaviour uses."""

    def __init__(self, limit: dict[str, Any], *, events: list[Event] | None = None, baseline_tps: float = 1494.7,
                 offered: float | None = 1494.7) -> None:
        self.scenario = SimpleNamespace(fault=SimpleNamespace(resource_limit=ResourceLimit.model_validate(limit),
                                                              type="resource_limit", duration=360.0), repeat=None)
        self.facts: dict[str, Any] = {}
        self.not_measured: dict[str, str] = {}
        self.disclosures: list[str] = []
        self._events = events or []
        self.baseline = SimpleNamespace(tps=baseline_tps, p99_ms=10.0)
        self.attached_rate_tps = offered
        self.t0_ns: int | None = None
        self.aimed: dict[str, Any] | None = None
        self.adapter = SimpleNamespace(crash_restart_log_patterns=lambda: ("terminated by signal",),
                                       checkpoint_log_entry=lambda line: None)
        self.alert_answer: dict[str, Any] = {"fired": None, "note": "no alert source"}

    def events(self) -> list[Event]:
        return self._events

    def aim_fault_at(self, target: dict[str, Any]) -> None:
        self.aimed = target

    def phase_timeout_s(self, phase: str) -> float:
        return 120.0

    async def alert_measure(self, measure: str, alert: str, since: float, until: float) -> Any:
        self.facts.setdefault("alerts", {})[measure] = {"alert": alert, **self.alert_answer}
        fired = self.alert_answer.get("fired")
        if isinstance(fired, bool):
            return fired
        self.not_measured[measure] = self.alert_answer.get("note", "")
        return NOT_MEASURED


CPU50 = {"resource": "cpu", "level_pct": 50}
CPU80 = {"resource": "cpu", "level_of_measured_use": 0.8}
CPU60 = {"resource": "cpu", "level_of_measured_use": 0.6}
DISK = {"resource": "disk_write_iops", "write_iops": 600}


def fault(ctx: Ctx, *, baseline: tuple[float, float] = (0, 600)) -> rl.ResourceLimitFault:
    f = rl.ResourceLimitFault(ctx)
    f._baseline_ns = {"start": int(baseline[0] * S), "end": int(baseline[1] * S)}
    return f


def baseline_samples(cores: float = 1.3, throttled_end: int = 0) -> list[Event]:
    return [cg(0, usage_s=0), cg(600, usage_s=600 * cores, throttled=throttled_end)]


# --- the arithmetic -------------------------------------------------------------------------------


def test_cores_and_derived_levels() -> None:
    samples = [(int(t * S), {"usage_usec": int(u * 1e6)}) for t, u in [(0, 0), (600, 780)]]
    cores = rl.cores_used(samples, 0, 600 * S)
    assert cores == pytest.approx(1.3)
    assert rl.derived_level_pct(0.8, 1.3) == 104 and rl.derived_level_pct(0.6, 1.3) == 78
    assert rl.cores_used(samples[:1], 0, 600 * S) is None                # one sample measures nothing


def test_expected_loss_by_the_service_demand_rule() -> None:
    e = rl.expectation(level_pct=50, cores=1.3, baseline_tps=1494.7, offered_tps=1494.7)
    assert e["expected_tps_ratio"] == pytest.approx(0.3846, abs=1e-4) and e["expected_loss"] == pytest.approx(0.6154, abs=1e-4)
    above = rl.expectation(level_pct=200, cores=1.3, baseline_tps=1494.7, offered_tps=1494.7)
    assert above["expected_loss"] == 0.0                                 # a limit above the use cuts nothing


@pytest.mark.parametrize(("tps_ratio", "amplification"), [(0.30, 1.1375), (0.15, 1.3812)])
def test_amplification(tps_ratio: float, amplification: float) -> None:
    out = rl.proportion(tps_ratio, 0.3846, 0.6154, 0.05)
    assert out["amplification"] == pytest.approx(amplification, abs=1e-3)
    assert out["limit_tps_ratio_zero_loss"] is NOT_APPLICABLE
    assert out["proportion_ok"] is (tps_ratio == 0.30)                  # 70% lost passes, 85% lost fails
    assert out["proportion_rule"] == "amplification"


@pytest.mark.parametrize(("tps_ratio", "passes"), [(0.97, True), (0.93, False)])
def test_below_the_zero_loss_floor_the_95_percent_rule_is_judged(tps_ratio: float, passes: bool) -> None:
    out = rl.proportion(tps_ratio, 0.97, 0.03, 0.05)
    assert out["amplification"] is NOT_APPLICABLE
    assert out["proportion_ok"] is passes and out["proportion_rule"] == "zero_loss"


def test_efficiency_is_actual_over_expected() -> None:
    assert rl.proportion(0.30, 0.3846, 0.6154, 0.05)["efficiency"] == pytest.approx(0.78, abs=1e-2)


# --- the level and invalid baselines (before the fault) ---------------------------------------------


def test_e01b_aims_the_driver_at_80_percent_of_the_measured_use() -> None:
    ctx = Ctx(CPU80, events=baseline_samples(1.3))
    asyncio.run(fault(ctx).before_inject())
    assert ctx.aimed == {"limit_pct": 104} and ctx.facts["limit_level"]["limit_pct"] == 104
    assert any("CPUQuota=104%" in d for d in ctx.disclosures)


def test_e01a_keeps_its_fixed_level() -> None:
    ctx = Ctx(CPU50, events=baseline_samples(1.3))
    asyncio.run(fault(ctx).before_inject())
    assert ctx.aimed is None and ctx.facts["limit_level"]["limit_pct"] == 50


def test_a_derived_level_of_zero_is_invalid() -> None:
    ctx = Ctx(CPU60, events=baseline_samples(0.01))
    with pytest.raises(PhaseAbort, match="no meaningful CPU limit"):
        asyncio.run(fault(ctx).before_inject())


def test_an_unmeasured_use_is_invalid_for_a_derived_level() -> None:
    ctx = Ctx(CPU80, events=[cg(0, usage_s=0)])
    with pytest.raises(PhaseAbort, match="could not be measured"):
        asyncio.run(fault(ctx).before_inject())


def test_throttling_in_the_baseline_is_invalid() -> None:
    ctx = Ctx(CPU50, events=baseline_samples(1.3, throttled_end=4))
    with pytest.raises(PhaseAbort, match="grew by 4 in the baseline"):
        asyncio.run(fault(ctx).before_inject())


# --- judging the hold -------------------------------------------------------------------------------

HOLD = (700, 1060)


def held(ctx: Ctx, f: rl.ResourceLimitFault, *, tps_ratio: float = 0.30) -> None:
    ctx.t0_ns = HOLD[0] * S
    ctx.facts["hold"] = {"start_mono_ns": HOLD[0] * S, "end_mono_ns": HOLD[1] * S, "end_wall_s": 1.8e9 + HOLD[1]}
    ctx.facts["resource_limit"] = {"applied": True, "applied_at_wall_s": 1.8e9 + HOLD[0], "device": "253:0"}
    f._released = {"released": {"limits_left": [], "throttled_growth_after": 0, "cpu_max_after": "max 100000"}}

    async def ratios(events: list[Event]) -> dict[str, Any]:
        return {"oltp_tps_ratio": tps_ratio, "oltp_p99_ratio": 40.0}
    f.__class__.__bases__[0].measure = lambda self, events: ratios(events)   # HeldFault's load ratios


@pytest.fixture(autouse=True)
def _restore_heldfault_measure() -> Any:
    from resilience_tests.control.faults.base import HeldFault
    original = HeldFault.measure
    yield
    HeldFault.measure = original


def hold_events(*, throttled_at_30s: int = 120, probe_s: float = 0.02, probe_ok: bool = True,
                wios_per_s: float = 0.0, crash: bool = False) -> list[Event]:
    out = baseline_samples(1.3)
    out += [cg(HOLD[0], usage_s=900, periods=0, throttled=0),
            cg(HOLD[0] + 30, usage_s=915, periods=300, throttled=throttled_at_30s, frozen_us=15_000_000,
               wios=int(30 * wios_per_s)),
            cg(HOLD[1], usage_s=1080, periods=3600, throttled=3600 if throttled_at_30s else 0, frozen_us=180_000_000,
               wios=int(360 * wios_per_s))]
    out += [ev(t, rl.SOURCE, "probe", ok=probe_ok, probe_s=probe_s) for t in range(HOLD[0], HOLD[1], 10)]
    out += [ev(t, "write_prober", "write_probe", ok=True) for t in range(HOLD[0] - 10, HOLD[1] + 10, 2)]
    out += [ev(HOLD[0] + 5, "log_tailer", "log_line", line="LOG:  checkpoint starting: time")]
    if crash:
        out += [ev(HOLD[0] + 50, "log_tailer", "log_line", line="server process (PID 7) was terminated by signal 9")]
    return out


def measured(limit: dict[str, Any], events: list[Event], **kw: Any) -> tuple[dict[str, Any], Ctx]:
    ctx = Ctx(limit, events=events)
    f = fault(ctx)
    asyncio.run(f.before_inject())
    held(ctx, f, **kw)
    return asyncio.run(f.measure(events)), ctx


def test_a_cpu_run_that_throttled_and_slowed_in_proportion() -> None:
    m, ctx = measured(CPU50, hold_events())
    assert m["fault_confirmed"] is True
    assert m["amplification"] == pytest.approx(1.1375, abs=1e-3) and m["limit_tps_ratio_zero_loss"] is NOT_APPLICABLE
    assert m["proportion_ok"] is True
    assert m["throttled_share"] == pytest.approx(1.0) and m["throttled_s"] == pytest.approx(180.0)
    assert m["probe_max_s"] == 0.02 and m["probe_failures"] == 0
    assert m["server_crash_restarts"] == 0 and m["limit_restored"] is True
    assert m["writer_max_gap_s"] == 2.0


def test_no_throttling_within_60_s_is_not_confirmed() -> None:
    m, _ = measured(CPU50, hold_events(throttled_at_30s=0))
    assert m["fault_confirmed"] is False


def test_a_limit_that_did_not_read_back_is_not_confirmed() -> None:
    ctx = Ctx(CPU50, events=hold_events())
    f = fault(ctx)
    asyncio.run(f.before_inject())
    held(ctx, f)
    ctx.facts["resource_limit"]["applied"] = False
    assert asyncio.run(f.measure(ctx.events()))["fault_confirmed"] is False


def test_no_samples_after_the_limit_is_not_measured_never_zero() -> None:
    events = baseline_samples(1.3) + [ev(t, rl.SOURCE, "probe", ok=True, probe_s=0.02) for t in range(700, 1060, 10)]
    m, ctx = measured(CPU50, events)
    assert m["fault_confirmed"] is NOT_MEASURED and "not sampled" in ctx.not_measured["fault_confirmed"]


def test_a_slow_probe_fails_and_a_failed_probe_is_counted() -> None:
    m, _ = measured(CPU50, hold_events(probe_s=5.2))
    assert m["probe_max_s"] == 5.2 and not m["probe_max_s"] <= 5
    m, _ = measured(CPU50, hold_events(probe_ok=False))
    assert m["probe_failures"] == 36


def test_a_crash_in_the_hold_is_counted() -> None:
    m, _ = measured(CPU50, hold_events(crash=True))
    assert m["server_crash_restarts"] == 1


def test_amplification_fails_when_the_slowdown_is_out_of_proportion() -> None:
    m, _ = measured(CPU50, hold_events(), tps_ratio=0.15)
    assert m["amplification"] > 1.25 and m["proportion_ok"] is False


def test_a_limit_left_after_removal_is_not_restored() -> None:
    ctx = Ctx(CPU50, events=hold_events())
    f = fault(ctx)
    asyncio.run(f.before_inject())
    held(ctx, f)
    f._released = {"released": {"limits_left": ["cpu.max 50000 100000"], "throttled_growth_after": 0}}
    assert asyncio.run(f.measure(ctx.events()))["limit_restored"] is False
    f._released = {"released": {"limits_left": [], "throttled_growth_after": 5}}
    assert asyncio.run(f.measure(ctx.events()))["limit_restored"] is False


def test_back_to_normal_is_judged_as_nl_n_i01a() -> None:
    f = fault(Ctx(CPU50))
    assert f.slo_tps_fraction() == 0.95
    from resilience_tests.analysis import rto_decomposer
    assert f.slo_tps_window_s() == rto_decomposer.SLO_SUSTAIN_S


def test_an_open_checkpoint_from_the_hold_is_incomplete(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rl, "CHECKPOINT_WAIT_EXTRA_S", -1e9)            # do not wait in the test
    ctx = Ctx(CPU50, events=hold_events())
    ctx.adapter.checkpoint_log_entry = lambda line: {"event": "start", "flags": ["time"]} if "starting" in line else None
    f = fault(ctx)
    asyncio.run(f.before_inject())
    held(ctx, f)
    m = asyncio.run(f.measure(ctx.events()))
    assert m["checkpoints_incomplete"] == 1


def test_a_wal_directory_over_one_and_a_half_max_wal_size_fails() -> None:
    events = hold_events() + [ev(800, "bulk_load", "wal_dir", bytes=int(1.6 * 8 * 1024 ** 3))]
    ctx = Ctx(CPU50, events=events)
    f = fault(ctx)
    f._observed = {"max_wal_size_bytes": str(8 * 1024 ** 3)}
    asyncio.run(f.before_inject())
    held(ctx, f)
    m = asyncio.run(f.measure(events))
    assert m["wal_dir_peak_ratio"] == pytest.approx(1.6) and not m["wal_dir_peak_ratio"] <= 1.5


# --- the disk run ----------------------------------------------------------------------------------


def walsync(t_s: float, n: int) -> Event:
    return ev(t_s, "db_activity", "sample", wait_events={"IO:WALSync": n} if n else {})


@pytest.mark.parametrize(("rate", "hold_wait", "confirmed"), [(420.0, 3, False), (580.0, 3, True), (580.0, 0, False)])
def test_the_disk_run_is_confirmed_by_writes_at_the_limit_and_waits(rate: float, hold_wait: int, confirmed: bool) -> None:
    events = hold_events(wios_per_s=rate) + [walsync(100, 0), walsync(200, 0)] + [walsync(800, hold_wait), walsync(900, hold_wait)]
    m, _ = measured(DISK, events)
    assert m["fault_confirmed"] is confirmed
    assert m["disk_writes_per_s_mean"] == pytest.approx(rate, rel=0.01) and m["disk_device"] == "253:0"
    assert m["amplification"] is NOT_APPLICABLE and m["limit_tps_ratio_zero_loss"] is NOT_APPLICABLE
    assert m["proportion_ok"] is NOT_APPLICABLE                       # not gated on the disk run


# --- report only: the alert ------------------------------------------------------------------------


def test_the_alert_and_its_detection_time_are_reported() -> None:
    ctx = Ctx(CPU50, events=hold_events())
    ctx.alert_answer = {"fired": True, "first_firing_wall_s": 1.8e9 + HOLD[0] + 17}
    f = fault(ctx)
    asyncio.run(f.before_inject())
    held(ctx, f)
    m = asyncio.run(f.measure(ctx.events()))
    assert m["throttling_alerted"] is True and m["throttling_mttd_s"] == 17.0


def test_an_unknown_alert_is_not_measured_and_judges_nothing() -> None:
    m, ctx = measured(CPU50, hold_events())
    assert m["throttling_alerted"] is NOT_MEASURED and "throttling_alerted" in ctx.not_measured
    assert m["fault_confirmed"] is True                                  # the verdict's inputs are unchanged


# --- invalid: the harness was the limit ----------------------------------------------------------------


def test_a_late_workload_driver_in_the_hold_is_invalid() -> None:
    events = hold_events() + [ev(800, "workload", "driver_load", loop_lag_s=[0.25], cpu_share=[0.4])]
    ctx = Ctx(CPU50, events=events)
    f = fault(ctx)
    held(ctx, f)
    assert "driver's event loop ran 0.25 s late" in (f.run_invalid({}) or "")
