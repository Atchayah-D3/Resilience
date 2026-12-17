"""Attached runs judged against the calibrated normal (specs/011-calibrated-normal): refused before
anything changes when no calibration fits, a baseline that is not normal never judged (wait,
measure once more, abort), the verdict against both the own baseline and the calibration, and the
baseline's background flagged (resilience_tests/control/orchestrator.py)."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from resilience_tests.control.orchestrator import PhaseAbort, TestOrchestrator
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.probes import service_load
from resilience_tests.execution.workload import calibration as cal
from resilience_tests.execution.workload.driver import MeasuredWindow
from resilience_tests.observability.event_stream import Event

USED = {"profile": "tpcc", "concurrency": 64, "rate_tps": 1200.0}
NORMAL = {"60": {"window_s": 60, "high_normal_p99_ms": 95.0, "low_normal_tps": 1150.0, "sliding_windows": 715},
          "120": {"window_s": 120, "high_normal_p99_ms": 88.0, "low_normal_tps": 1160.0, "sliding_windows": 709}}


class StateAdapter:
    async def state_fingerprint(self):
        return {"engine": "PostgreSQL 17.11", "settings": {"max_wal_size": "1024"}, "database_bytes": 38e9,
                "dead_share": 0.01, "vacuum": []}


@pytest.fixture
def env(tmp_path, monkeypatch):
    async def machine(node):
        return {"machine": {"cpus": 8, "mem_kb": 15990000}, "limits": {"MemoryMax": "infinity"}}
    monkeypatch.setattr(service_load, "machine_fingerprint", machine)
    profile = load_profile("e2-u22-3")
    return profile.model_copy(update={"driver_host": profile.driver_host.model_copy(update={"run_dir": str(tmp_path)})})


def stored(profile, normal=NORMAL, **over):
    """A usable calibration of exactly this fake database state."""
    current = asyncio.run(cal.current_fingerprint(StateAdapter(), profile.nodes[0], USED, {}))
    record = {"format": cal.FORMAT, "id": "calibration-oltp-common-1", "created_wall": 1.0, "status": "accepted",
              "span_wall": [__import__("time").time() - 7300, __import__("time").time() - 100],
              "workload": {"file": "oltp-common.yaml"}, "fingerprint": cal.stored_fingerprint(current),
              "ranges": {"database_bytes": [37e9, 39e9], "dead_share": [0.005, 0.03]}, "normal": normal,
              "background": {"per_window": {"120": {"max_checkpoints": 15, "max_autovacuum_workers": 3}},
                             "other_load_p95_pct": 4.0}}
    record.update(over)
    cal.CalibrationStore(profile.driver_host.run_dir).save(record)
    return record


def loader(profile, server_settings=None, duration_s=120, max_data_growth_pct=None, allow_data_growth=False):
    attached = SimpleNamespace(used=USED, info={"id": "oltp-common"}, calibration=None)
    return SimpleNamespace(attached=attached, adapter=StateAdapter(), node=profile.nodes[0], profile=profile,
                           scenario=SimpleNamespace(id="NL-N-I06b", server_settings=server_settings or {},
                                                    max_data_growth_pct=max_data_growth_pct,
                                                    steady_state=SimpleNamespace(duration_s=duration_s)),
                           facts={}, disclosures=[], calibration=None,
                           options=SimpleNamespace(allow_data_growth=allow_data_growth))


def load(o):
    asyncio.run(TestOrchestrator._load_calibration(o))


# --- init: refused before anything changes -------------------------------------------------------------

def test_no_calibration_refuses_with_the_command(env):
    o = loader(env)
    with pytest.raises(PhaseAbort, match="no usable calibration.*none was taken.*calibrate --env e2-u22-3"):
        load(o)
    assert o.calibration is None and o.attached.calibration is None


def test_a_fitting_calibration_is_used_by_every_check(env):
    record = stored(env)
    o = loader(env)
    load(o)
    assert o.calibration["id"] == record["id"] and o.attached.calibration["id"] == record["id"]
    assert o.facts["calibration"]["normal"].keys() == {"60", "120"}
    assert "Judged against the calibration calibration-oltp-common-1" in o.disclosures[0]


def test_a_calibration_that_no_longer_fits_is_named(env):
    stored(env, ranges={"database_bytes": [30e9, 32e9], "dead_share": [0.005, 0.03]})   # the data grew since
    with pytest.raises(PhaseAbort, match="calibration-oltp-common-1 no longer fits: the database grew"):
        load(loader(env))


def test_a_scenario_with_a_starting_size_runs_on_data_near_the_loaded_size(env):
    stored(env)                                                  # loaded at 37 GB; the data is 38 GB (+2.7%)
    o = loader(env, max_data_growth_pct=5)
    load(o)
    assert o.facts["data_growth_at_start"] == {"ok": True, "growth_pct": 2.7, "size": 38e9, "loaded": 37e9, "max_pct": 5,
                                              "allowed": False}
    assert o.facts["calibration"]["loaded_bytes"] == 37e9


def test_a_scenario_with_a_starting_size_is_never_judged_on_grown_data(env):
    """The 6b lines were set on freshly loaded data: run on grown data the run is refused, never judged."""
    stored(env, ranges={"database_bytes": [35e9, 39e9], "dead_share": [0.005, 0.03]})   # 38 GB is +8.6%
    load(loader(env))                                            # no starting size: fits the calibration
    with pytest.raises(PhaseAbort, match=r"NL-N-I06b runs only on data at most 5% above.*38.00 GB, 8.6% above "
                                         r"the 35.00 GB.*reload the data first"):
        load(loader(env, max_data_growth_pct=5))


def test_grown_data_allowed_on_purpose_is_run_and_disclosed_never_silently(env):
    stored(env, ranges={"database_bytes": [35e9, 39e9], "dead_share": [0.005, 0.03]})   # 38 GB is +8.6%
    o = loader(env, max_data_growth_pct=5, allow_data_growth=True)
    load(o)
    assert o.facts["data_growth_at_start"]["ok"] is False and o.facts["data_growth_at_start"]["allowed"] is True
    assert any("Run on grown data on purpose" in d and "8.57% above" in d for d in o.disclosures)


def test_a_baseline_length_the_calibration_does_not_serve_is_refused(env):
    stored(env)
    with pytest.raises(PhaseAbort, match="does not serve this scenario's 600 s baseline"):
        load(loader(env, duration_s=600))


def test_a_speed_affecting_setting_needs_its_own_calibration(env):
    stored(env)                                         # the normal one only
    with pytest.raises(PhaseAbort, match="none was taken for this database state with work_mem=64MB"):
        load(loader(env, server_settings={"log_lock_waits": "on", "work_mem": "64MB"}))
    load(loader(env, server_settings={"log_lock_waits": "on", "deadlock_timeout": "1s"}))   # logging only: fine


def test_a_run_with_its_own_workload_is_not_calibrated_and_says_so(env):
    o = loader(env)
    o.attached = None
    load(o)
    assert o.calibration is None and "Not checked against a calibration" in o.disclosures[0]


# --- pre_fault: a baseline that is not normal is never judged -----------------------------------------

def window(p99, tps=1180.0):
    return MeasuredWindow(duration_s=120.0, commits=int(tps * 120), tps=tps, p99_ms=p99, journal_p99_ms=1.0,
                          errors=0, indeterminate=0)


def pre_fault(record, first, again=None, file_limit=3000):
    calls = {"waited": 0, "measured": 0, "extended": []}
    o = SimpleNamespace(baseline=first, calibration=record, facts={}, disclosures=[],
                        scenario=SimpleNamespace(steady_state=SimpleNamespace(duration_s=120, p99_latency_ms_max=file_limit,
                                                                              replication_lag_s_max=None)),
                        node=SimpleNamespace(role="standalone"), options=SimpleNamespace(stop_before_fault=True))
    o._tps_min = lambda: 900.0
    o._calibration_check = lambda what: TestOrchestrator._calibration_check(o, what)
    o._extend_phase = lambda seconds, why: calls["extended"].append(why)

    async def wait():
        calls["waited"] += 1

    async def settle():
        calls["settled"] = calls.get("settled", 0) + 1

    async def measure():
        calls["measured"] += 1
        o.baseline = again
    o._await_back_to_normal, o._measure_baseline, o._await_inside_edge = wait, measure, settle
    return o, calls


def run_pre_fault(o):
    return asyncio.run(TestOrchestrator._p_pre_fault(o))


def test_a_normal_baseline_goes_on_to_the_fault():
    o, calls = pre_fault({"id": "c1", "normal": NORMAL}, window(70.0))
    detail = run_pre_fault(o)
    assert calls == {"waited": 0, "measured": 0, "extended": []}
    assert o.facts["baseline_vs_calibration"]["outcome"] == "normal"
    assert all(v is True for v in detail["steady_state"].values())


def test_a_baseline_three_times_normal_is_measured_once_more_then_aborted():
    o, calls = pre_fault({"id": "c1", "normal": NORMAL}, window(264.0), again=window(264.0))
    with pytest.raises(PhaseAbort, match="baseline normal against the calibration c1.*above the calibrated high-normal 88.0 ms"):
        run_pre_fault(o)
    assert calls["waited"] == 1 and calls["measured"] == 1        # once more, never twice
    assert "measured it once more" in o.disclosures[0] and o.facts["baseline_not_normal_first"]["check"]["outcome"] == "not_normal"


def test_a_second_baseline_that_is_normal_is_used():
    o, calls = pre_fault({"id": "c1", "normal": NORMAL}, window(264.0), again=window(70.0))
    run_pre_fault(o)
    assert calls["measured"] == 1 and o.baseline.p99_ms == 70.0
    assert o.facts["baseline_vs_calibration"]["what"] == "baseline, measured again"


def test_with_a_calibration_the_files_own_p99_limit_no_longer_decides():
    o, _ = pre_fault({"id": "c1", "normal": NORMAL}, window(70.0), file_limit=50)        # 70 ms > the file's 50
    run_pre_fault(o)
    o, _ = pre_fault({"id": "c1", "normal": NORMAL}, window(2000.0), again=window(2000.0), file_limit=3000)
    with pytest.raises(PhaseAbort):                                                      # 2000 ms < the file's 3000
        run_pre_fault(o)


def test_without_a_calibration_the_file_limit_still_applies():
    o, calls = pre_fault(None, window(70.0), file_limit=50)
    with pytest.raises(PhaseAbort, match="p99_ms <= 50"):
        run_pre_fault(o)
    assert calls["measured"] == 0


def test_the_rate_floor_still_applies_with_a_calibration():
    o, _ = pre_fault({"id": "c1", "normal": NORMAL}, window(70.0, tps=850.0), again=window(70.0, tps=850.0))
    with pytest.raises(PhaseAbort, match="tps >= 900"):
        run_pre_fault(o)


def test_a_missing_p99_is_not_measured_and_never_normal():
    o, _ = pre_fault({"id": "c1", "normal": NORMAL}, window(None), again=window(None))
    with pytest.raises(PhaseAbort):
        run_pre_fault(o)
    assert o.facts["baseline_vs_calibration"]["outcome"] == "not_measured"


# --- the verdict: against both -----------------------------------------------------------------------

def recovery(record, p99):
    return SimpleNamespace(baseline=window(p99), calibration=record, facts={},
                           scenario=SimpleNamespace(steady_state=SimpleNamespace(duration_s=120)))


def test_recovery_is_judged_against_both_the_baseline_and_the_calibration():
    o = recovery({"id": "c1", "normal": NORMAL}, 130.0)          # a slow baseline the gate let through
    b = TestOrchestrator._recovery_baseline(o)
    assert b.p99_ms == 88.0 and b.tps == 1180.0                   # the calibration's high-normal is stricter
    assert o.facts["recovery_judged_against"]["source"] == "own baseline and calibration"
    o = recovery({"id": "c1", "normal": NORMAL}, 40.0)
    assert TestOrchestrator._recovery_baseline(o).p99_ms == 40.0  # a fast baseline stays the bound
    o = recovery(None, 130.0)
    assert TestOrchestrator._recovery_baseline(o).p99_ms == 130.0 and "recovery_judged_against" not in o.facts


# --- background flagged, never refused ----------------------------------------------------------------

def test_the_baselines_background_is_flagged_against_the_calibration():
    events = [Event(10, 1000.0, "db_activity", "sample", {"checkpoints": {"timed": 0, "requested": 0}, "autovacuum_workers": 1}),
              Event(20, 1060.0, "db_activity", "sample", {"checkpoints": {"timed": 0, "requested": 22}, "autovacuum_workers": 5}),
              Event(30, 1090.0, "service_load", "sample", {"other_pct": 25.0}),
              Event(99, 2000.0, "db_activity", "sample", {"checkpoints": {"timed": 0, "requested": 99}, "autovacuum_workers": 9})]
    record = {"id": "c1", "normal": NORMAL, "background": {"per_window": {"120": {"max_checkpoints": 15, "max_autovacuum_workers": 3}},
                                                           "other_load_p95_pct": 4.0}}
    o = SimpleNamespace(calibration=record, stream=SimpleNamespace(events=lambda: events), facts={}, disclosures=[],
                        windows_ns={"baseline_start": 5, "baseline_end": 50},
                        scenario=SimpleNamespace(steady_state=SimpleNamespace(duration_s=120)))
    TestOrchestrator._baseline_background(o)
    bg = o.facts["baseline_background"]
    assert bg["checkpoints"] == 22 and bg["autovacuum_workers"] == 5 and bg["other_load_p95_pct"] == 25.0
    assert len(bg["flags"]) == 3 and all(d.startswith("Baseline flagged (not refused)") for d in o.disclosures)
    assert o.facts["baseline_machine"]["baseline"]["other_cpu_pct"]["median"] == 25.0


def test_a_baseline_between_the_edge_and_one_and_a_half_times_it_is_no_longer_let_through():
    """3a today: high-normal 118.6 ms for 2-minute windows. A 150 ms baseline (7x the typical 21 ms)
    passed the old 1.5x bound (177.9 ms); now it is measured once more and, if still above, aborted."""
    normal = {"120": {"window_s": 120, "high_normal_p99_ms": 118.6, "low_normal_tps": 1888.0}}
    o, calls = pre_fault({"id": "c1", "normal": normal}, window(150.0, tps=1980.0), again=window(150.0, tps=1980.0))
    with pytest.raises(PhaseAbort, match="above the calibrated high-normal 118.6 ms"):
        run_pre_fault(o)
    assert calls["measured"] == 1
    o, _ = pre_fault({"id": "c1", "normal": normal}, window(8.5, tps=1985.0))     # today's real baseline: normal
    run_pre_fault(o)
    o, _ = pre_fault({"id": "c1", "normal": normal}, window(8.5, tps=1600.0), again=window(8.5, tps=1600.0))
    with pytest.raises(PhaseAbort, match="under the calibrated low-normal 1888 TPS"):     # -19% TPS: not normal now
        run_pre_fault(o)



# --- the wait inside the edge of normal before measuring again ----------------------------------------

def samples_for(now, seconds_p99, tps=1180):
    """1-second samples ending at `now`, oldest first: 2% of each second's transactions take the given ms."""
    from resilience_tests.execution.workload.histogram import latency_histogram
    out = []
    for i, p99 in enumerate(seconds_p99):
        t = now - len(seconds_p99) + i + 1
        out.append({"t_wall": t, "interval_s": 1.0, "commits": tps,
                    "latency_hist": latency_histogram([2.0] * (tps - tps // 50) + [p99] * (tps // 50))})   # 2% slow
    return out


def settling(record, feeds):
    """An orchestrator whose workload shows `feeds` (one list of samples per look)."""
    import time as _time
    looks = {"n": 0}

    def recent_samples(tail_bytes):
        i = min(looks["n"], len(feeds) - 1)
        looks["n"] += 1
        return feeds[i](_time.time())
    events = []
    o = SimpleNamespace(calibration=record, facts={}, disclosures=[],
                        scenario=SimpleNamespace(steady_state=SimpleNamespace(duration_s=120)),
                        attached=SimpleNamespace(recent_samples=recent_samples),
                        stream=SimpleNamespace(emit=lambda *a, **k: events.append(k)))
    return o, looks


def test_the_baseline_is_measured_again_only_once_the_workload_is_inside_the_edge():
    """10 Dec 2026, 3b: the first baseline fell in the tail of 3a's validate phase (p99 97 ms, 1,418
    TPS); measured again at once it was still disturbed (123 ms). Now the re-measure waits until the
    workload's own last 120 s are inside the calibrated edge."""
    disturbed = lambda now: samples_for(now, [300.0] * 120)                    # p99 300 ms > 88
    settled = lambda now: samples_for(now, [5.0] * 120)
    o, looks = settling({"id": "c1", "normal": NORMAL}, [disturbed, disturbed, settled])
    asyncio.run(TestOrchestrator._await_inside_edge(o, wait_s=30.0, poll_s=0.0))
    assert looks["n"] == 3 and o.facts["inside_edge_before_measuring_again"]["outcome"] == "normal"
    assert "inside the calibrated edge of normal" in o.disclosures[-1]


def test_a_workload_that_never_settles_is_not_measured_again_and_the_run_stops():
    o, _ = settling({"id": "c1", "normal": NORMAL}, [lambda now: samples_for(now, [300.0] * 120)])
    with pytest.raises(PhaseAbort, match="did not return inside the calibrated edge.*not measured again"):
        asyncio.run(TestOrchestrator._await_inside_edge(o, wait_s=0.05, poll_s=0.0))


def test_a_gap_in_the_samples_is_never_read_as_a_settled_workload():
    o, _ = settling({"id": "c1", "normal": NORMAL}, [lambda now: samples_for(now, [5.0] * 40)])   # 40 of 120 s
    with pytest.raises(PhaseAbort, match="only 40 s of samples in the last 120 s"):
        asyncio.run(TestOrchestrator._await_inside_edge(o, wait_s=0.05, poll_s=0.0))


def test_the_last_window_is_computed_from_the_workloads_own_samples():
    now = 1000.0
    w = cal.last_window(samples_for(now, [5.0] * 118 + [300.0, 300.0], tps=100), now, 120)
    assert w["complete"] and w["tps"] == 100.0 and w["p99_ms"] < 10       # 4 slow of 12,000: under 1%
    assert not cal.last_window(samples_for(now, [5.0] * 60), now, 120)["complete"]


def test_pre_fault_waits_inside_the_edge_before_measuring_again():
    o, calls = pre_fault({"id": "c1", "normal": NORMAL}, window(264.0), again=window(70.0))
    run_pre_fault(o)
    assert calls.get("settled") == 1 and calls["waited"] == 1 and calls["measured"] == 1
