"""The 2c storm's schedule (adapters/postgresql/leak.py), without a database: an attempt that comes
due while every worker is busy waits for the next free worker (at most STORM_MAX_LATE_S behind), so
the storm loses nothing to its own timing; what waits too long or outlives its level is dropped and
counted against its own level."""

from __future__ import annotations

import asyncio
import collections
import itertools
import time
from typing import Any

from resilience_tests.adapters.postgresql import leak as leak_mod
from resilience_tests.adapters.postgresql.leak import LeakMixin


class Storm(LeakMixin):
    """Only the storm's schedule: each attempt is refused after the next of `seconds`."""

    def __init__(self, cap: int, seconds: list[float]) -> None:
        self._seconds = itertools.cycle(seconds)
        self._leak = {"attempts": [], "storm": {"rate": 0.0, "level": None, "cap": cap, "levels": [], "kept": 0,
                                                "waiting": collections.deque(), "wake": asyncio.Event()}}
        self._leak_stop = asyncio.Event()

    async def _attempt(self) -> tuple[dict[str, Any], Any]:
        s = next(self._seconds)
        await asyncio.sleep(s)
        return {"outcome": "refused", "kind": "role_limit", "sqlstate": "53300", "seconds": s}, None


async def storm_levels(cap: int, seconds: list[float], rate: float, level_s: float) -> list[dict[str, Any]]:
    s = Storm(cap, seconds)
    loop = asyncio.create_task(s._storm_loop())
    await s.set_storm_rate(rate, 0)
    await asyncio.sleep(level_s)
    await s.set_storm_rate(0.0, 1)
    s._leak_stop.set()
    await loop
    return s._leak["storm"]["levels"]


def test_an_attempt_due_while_every_worker_is_busy_waits_for_the_next_free_one():
    # 2 workers, refusals of 3 ms and 13 ms (8 ms on average: up to 250 a second), 200 a second
    # asked: dropping what comes due while both are busy loses a good share; waiting loses ~none
    [lv] = asyncio.run(storm_levels(cap=2, seconds=[0.003, 0.013], rate=200.0, level_s=1.5))
    assert lv["due"] == lv["started"] + lv["skipped"]
    assert lv["started"] >= 0.97 * lv["due"], lv
    assert lv["late_max_s"] < 0.1 and lv["late_sum_s"] / lv["started"] < 0.02


def test_an_attempt_more_than_a_second_behind_or_left_at_the_level_end_is_dropped_and_counted():
    # 1 worker, 0.3 s per refusal, 10 a second asked: the worker manages about 3 a second, so the
    # rest wait, those more than STORM_MAX_LATE_S behind are dropped, the rest at the level's end too
    t = time.monotonic()
    [lv] = asyncio.run(storm_levels(cap=1, seconds=[0.3], rate=10.0, level_s=2.5))
    assert time.monotonic() - t < 4.0
    assert lv["due"] == lv["started"] + lv["skipped"] and lv["skipped"] > 0
    assert lv["late_max_s"] <= leak_mod.STORM_MAX_LATE_S + 0.05
    assert lv["started"] <= 10


def test_the_waiting_line_never_carries_an_attempt_into_the_next_level():
    async def two_levels() -> list[dict[str, Any]]:
        s = Storm(1, [0.2])
        loop = asyncio.create_task(s._storm_loop())
        await s.set_storm_rate(20.0, 0)
        await asyncio.sleep(0.5)
        await s.set_storm_rate(20.0, 1)
        await asyncio.sleep(0.5)
        await s.set_storm_rate(0.0, 2)
        s._leak_stop.set()
        await loop
        return s._leak["storm"]["levels"]
    levels = asyncio.run(two_levels())
    assert [lv["level"] for lv in levels] == [0, 1]
    for lv in levels:
        assert lv["due"] == lv["started"] + lv["skipped"], lv
