"""The 2c storm (adapters/postgresql/leak_storm.py), without a database: its schedule -- an attempt
that comes due while every worker is busy waits for the next free worker (at most STORM_MAX_LATE_S
behind), what waits too long or outlives its level is dropped and counted against its own level --,
its own load per level, and the separate process it runs in."""

from __future__ import annotations

import asyncio
import itertools
import os
import time
from typing import Any

from resilience_tests.adapters.postgresql import leak_storm
from resilience_tests.adapters.postgresql.leak_storm import (ProcessLoad, StormProcess, StormRunner, burst,
                                                             merge_levels, merge_states, pilot_step)


def refusing(seconds: list[float], spin: bool = False) -> Any:
    """An attempt refused after the next of `seconds` (waiting, or burning CPU when `spin`)."""
    cycle = itertools.cycle(seconds)

    async def attempt() -> dict[str, Any]:
        s = next(cycle)
        if spin:
            end = time.monotonic() + s
            while time.monotonic() < end:
                pass
        else:
            await asyncio.sleep(s)
        return {"outcome": "refused", "kind": "role_limit", "sqlstate": "53300", "seconds": s}
    return attempt


async def run_levels(runner: StormRunner, plan: list[tuple[float, float]]) -> list[dict[str, Any]]:
    task = asyncio.create_task(runner.run())
    for i, (rate, level_s) in enumerate(plan):
        runner.set_rate(rate, i)
        await asyncio.sleep(level_s)
    runner.end()
    await task
    return runner.state()["levels"]


def storm_levels(cap: int, seconds: list[float], rate: float, level_s: float) -> list[dict[str, Any]]:
    return asyncio.run(run_levels(StormRunner(refusing(seconds), cap), [(rate, level_s)]))


def test_an_attempt_due_while_every_worker_is_busy_waits_for_the_next_free_one():
    # 2 workers, refusals of 3 ms and 13 ms (8 ms on average: up to 250 a second), 200 a second
    # asked: dropping what comes due while both are busy loses a good share; waiting loses ~none
    [lv] = storm_levels(cap=2, seconds=[0.003, 0.013], rate=200.0, level_s=1.5)
    assert lv["due"] == lv["started"] + lv["skipped"]
    assert lv["started"] >= 0.97 * lv["due"], lv
    assert lv["late_max_s"] < 0.1 and lv["late_sum_s"] / lv["started"] < 0.02


def test_an_attempt_more_than_a_second_behind_or_left_at_the_level_end_is_dropped_and_counted():
    # 1 worker, 0.3 s per refusal, 10 a second asked: the worker manages about 3 a second, so the
    # rest wait, those more than STORM_MAX_LATE_S behind are dropped, the rest at the level's end too
    t = time.monotonic()
    [lv] = storm_levels(cap=1, seconds=[0.3], rate=10.0, level_s=2.5)
    assert time.monotonic() - t < 4.0
    assert lv["due"] == lv["started"] + lv["skipped"] and lv["skipped"] > 0
    assert lv["late_max_s"] <= leak_storm.STORM_MAX_LATE_S + 0.05
    assert lv["started"] <= 10


def test_the_waiting_line_never_carries_an_attempt_into_the_next_level():
    levels = asyncio.run(run_levels(StormRunner(refusing([0.2]), 1), [(20.0, 0.5), (20.0, 0.5)]))
    assert [lv["level"] for lv in levels] == [0, 1]
    for lv in levels:
        assert lv["due"] == lv["started"] + lv["skipped"], lv


def test_each_level_carries_the_storm_process_cpu_and_loop_delay(monkeypatch):
    monkeypatch.setattr(leak_storm, "LOAD_INTERVAL_S", 0.25)
    # level 0 waits on the "database" (no CPU); level 1 burns CPU in every attempt: one core near full
    calm, busy = refusing([0.01]), refusing([0.01], spin=True)
    flip = {"busy": False}

    async def attempt() -> dict[str, Any]:
        return await (busy if flip["busy"] else calm)()

    async def scenario() -> list[dict[str, Any]]:
        runner = StormRunner(attempt, 2)
        task = asyncio.create_task(runner.run())
        runner.set_rate(50.0, 0)
        await asyncio.sleep(1.2)
        flip["busy"] = True
        runner.set_rate(200.0, 1)
        await asyncio.sleep(1.2)
        runner.end()
        await task
        state = runner.state()
        assert state["load"] and state["pid"] == os.getpid()
        return state["levels"]
    calm_lv, busy_lv = asyncio.run(scenario())
    assert calm_lv["load_samples"] >= 3 and busy_lv["load_samples"] >= 3
    assert calm_lv["proc_cpu_pct_mean"] < 50.0, calm_lv
    # the first sample of a level may straddle the change of level: the mean is lower than the max
    assert busy_lv["proc_cpu_pct_max"] >= 80.0 and busy_lv["proc_cpu_pct_mean"] >= 60.0, busy_lv
    assert busy_lv["loop_lag_max_s"] > calm_lv["loop_lag_max_s"]
    assert "proc_cpu_pct_sum" not in busy_lv


def test_a_level_too_short_for_one_load_sample_reports_none_not_zero():
    [lv] = storm_levels(cap=1, seconds=[0.001], rate=10.0, level_s=0.2)
    assert lv["load_samples"] == 0
    assert lv["proc_cpu_pct_mean"] is None and lv["proc_cpu_pct_max"] is None and lv["loop_lag_max_s"] is None


def test_process_load_is_this_process_in_percent_of_one_core():
    load = ProcessLoad()
    time.sleep(0.2)
    assert load() < 20.0                     # asleep: no CPU
    end = time.monotonic() + 0.3
    while time.monotonic() < end:
        pass
    assert load() > 70.0                     # spinning: one core


async def fake_login(seconds: float) -> dict[str, Any]:
    """The storm process's attempt in these tests (importable by name: spawn pickles it by reference)."""
    await asyncio.sleep(seconds)
    return {"t_mono_ns": time.monotonic_ns(), "outcome": "refused", "kind": "role_limit", "sqlstate": "53300",
            "seconds": seconds}


async def spin_login(seconds: float) -> dict[str, Any]:
    """As fake_login, but burning the CPU the whole time (a login whose cost is all on this side)."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        pass
    await asyncio.sleep(0)
    return {"t_mono_ns": time.monotonic_ns(), "outcome": "refused", "kind": "role_limit", "sqlstate": "53300",
            "seconds": seconds}


def test_a_burst_makes_attempts_back_to_back_and_counts_the_wrong_ones():
    outcomes = itertools.cycle([{"outcome": "refused", "kind": "role_limit", "seconds": 0.001},
                                {"outcome": "refused", "kind": "server_full", "seconds": 0.002},
                                {"outcome": "opened", "seconds": 0.003}])

    async def attempt() -> dict[str, Any]:
        await asyncio.sleep(0.001)
        return next(outcomes)
    out = asyncio.run(burst(attempt, 2, 0.2))
    assert out["attempts"] > 10 and out["rate_per_s"] > 50 and out["pid"] == os.getpid()
    assert out["wrong"] >= out["attempts"] // 3 and out["max_s"] == 0.003     # a full server or one opened is wrong
    assert out["cpu_pct"] < 80.0                                              # waiting costs no CPU


def test_the_pilot_burst_runs_in_the_storm_process():
    async def scenario() -> dict[str, Any]:
        proc = StormProcess(fake_login, (0.002,), cap=1)
        await proc.start()
        try:
            return await proc.burst(2, 0.3)
        finally:
            await proc.stop()
    out = asyncio.run(scenario())
    assert out["pid"] != os.getpid() and out["attempts"] > 20 and out["wrong"] == 0


def level(lv: int = 0, **over: Any) -> dict[str, Any]:
    return {"level": lv, "rate_target": 100.0, "started_mono_ns": 1_000, "ended_mono_ns": 181_000, "due": 18000,
            "skipped": 0, "started": 18000, "attempts": 18000, "refused": {"role_limit": 18000}, "opened": 0,
            "errors": 0, "max_s": 0.02, "late_max_s": 0.05, "late_sum_s": 9.0, "load_samples": 180,
            "proc_cpu_pct_mean": 40.0, "proc_cpu_pct_max": 60.0, "loop_lag_max_s": 0.004, **over}


def test_the_levels_of_several_storm_processes_add_up():
    a = [level(), level(1, rate_target=200.0)]
    b = [level(started_mono_ns=900, ended_mono_ns=181_500, refused={"role_limit": 17990, "server_full": 10},
               proc_cpu_pct_mean=55.0, max_s=0.08), level(1, rate_target=200.0, ended_mono_ns=None)]
    l0, l1 = merge_levels([a, b])
    assert (l0["processes"], l0["rate_target"], l0["started"], l0["due"]) == (2, 200.0, 36000, 36000)
    assert (l0["started_mono_ns"], l0["ended_mono_ns"]) == (900, 181_500)        # first start to last end
    assert l0["refused"] == {"role_limit": 35990, "server_full": 10} and l0["max_s"] == 0.08
    assert l0["proc_cpu_pct_mean"] == 55.0 and l0["proc_cpu_pct_each"] == [40.0, 55.0]   # the busiest process
    assert l1["ended_mono_ns"] is None and l1["rate_target"] == 400.0          # still open in one process
    unmeasured = merge_levels([[level()], [level(proc_cpu_pct_mean=None)]])[0]
    assert unmeasured["proc_cpu_pct_mean"] is None                          # never taken as light
    state = merge_states([{"pid": 11, "levels": a, "attempts": [{"outcome": "refused"}], "load": [{"cpu_pct": 1}]},
                          {"pid": 12, "levels": b, "attempts": [], "load": [{"cpu_pct": 2}]}])
    assert state["pids"] == [11, 12] and state["attempts"] == [{"outcome": "refused", "pid": 11}]
    assert [x["pid"] for x in state["load"]] == [11, 12] and len(state["levels"]) == 2


def test_a_pilot_step_adds_the_rates_and_keeps_the_busiest_process():
    step = pilot_step(3, 1, [{"attempts": 2300, "rate_per_s": 230.0, "cpu_pct": 51.0, "wrong": 0, "max_s": 0.01},
                             {"attempts": 2280, "rate_per_s": 228.0, "cpu_pct": 56.4, "wrong": 0, "max_s": 0.03},
                             {"attempts": 2310, "rate_per_s": 231.0, "cpu_pct": 50.2, "wrong": 1, "max_s": 0.02}])
    assert step == {"processes": 3, "per_process": 1, "in_flight": 3, "attempts": 6890, "rate_per_s": 689.0,
                    "cpu_busy_pct": 56.4, "cpu_each_pct": [51.0, 56.4, 50.2], "wrong": 1, "max_s": 0.03}


def test_the_storm_runs_in_a_process_of_its_own_and_reports_its_levels():
    async def scenario() -> dict[str, Any]:
        proc = StormProcess(fake_login, (0.005,), cap=2)
        pid = await proc.start()
        assert pid != os.getpid()
        await proc.set_rate(50.0, 0)
        await asyncio.sleep(1.5)
        live = await proc.state()
        assert live["levels"][0]["due"] > 0
        await proc.set_rate(0.0, 1)
        final = await proc.stop()
        assert proc._proc is not None and not proc._proc.is_alive()
        assert await proc.stop() is final                     # idempotent
        return final or {}
    final = asyncio.run(scenario())
    [lv] = final["levels"]
    assert final["pid"] != os.getpid()
    assert lv["ended_mono_ns"] is not None and 0 < lv["due"] == lv["started"] + lv["skipped"]
    assert lv["refused"] == {"role_limit": lv["attempts"]} and lv["load_samples"] >= 1
    assert isinstance(lv["proc_cpu_pct_mean"], float)
    assert final["attempts"] and all(a["level"] == 0 for a in final["attempts"])


def test_the_storm_process_stops_when_the_run_is_gone():
    async def scenario() -> Any:
        proc = StormProcess(fake_login, (0.005,), cap=1)
        await proc.start()
        await proc.set_rate(20.0, 0)
        assert proc._pipe is not None and proc._proc is not None
        proc._pipe.close()                                     # the run's end of the pipe closes
        await asyncio.to_thread(proc._proc.join, 10.0)
        return proc._proc
    p = asyncio.run(scenario())
    assert not p.is_alive() and p.exitcode == 0
