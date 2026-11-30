"""Limit test 1 and the temporary data of the reports (NL-N-I01a / NL-N-I01b).

The case it exists for (e2-u22-3, run NL-N-I01b-20261127T114618Z-81cf71, 283 warehouses, 98.8 M
order lines, work_mem = 1GB, the target's CPU 98-100% busy): limit test 1 had written 3.93 GB of
the 4 GB temp_file_limit when the 5-minute hold ended; the harness cancelled it, scored
temp_limit_enforced = False (as if the database had let it pass the limit) and reported 0.0 GB of
temporary data, because the server counts a temporary file only when it is closed -- after the last
sample taken while the reports ran.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from resilience_tests.adapters.postgresql import analytics as pga
from resilience_tests.analysis.predicates import NOT_MEASURED
from tests.test_analytics_fault import fault

GB = 1024 ** 3
RUN_81CF71 = 4_223_074_304            # the server's temp_bytes rise when limit test 1 was cancelled (4 files)
COUNTER = 1_124_385_677_464           # pg_stat_database.temp_bytes while the reports ran (it did not move)


def state(temp=None, closed=..., timeout=None):
    """The reports' state as analytics_state() returns it."""
    samples = [{"temp_bytes": COUNTER, "temp_files": 148197} for _ in range(3)]
    if closed is ...:
        closed = {"sessions_open": 0, "temp_bytes": COUNTER + RUN_81CF71, "temp_files": 148201}
    tests = {"limit_timeout": timeout or {"outcome": "error", "sqlstate": "57014", "seconds": 120.05}}
    if temp is not None:
        tests["limit_temp"] = temp
    return {"samples": samples, "closed_sample": closed, "limit_tests": tests}


CANCELLED = {"outcome": "cancelled", "sqlstate": None, "seconds": 302.641}


# --- fix 2: a limit test that never reached the limit is not measured, never False --------------------


def test_limit_test_1_cancelled_at_the_end_of_the_hold_is_not_measured_never_false(tmp_path):
    f = fault(tmp_path)
    out = f._limit_tests(state(CANCELLED))
    assert str(out["temp_limit_enforced"]) == str(NOT_MEASURED)       # still a fail, but not "not enforced"
    why = f.ctx.not_measured["temp_limit_enforced"]
    assert "did not reach the temp_file_limit" in why and "cancelled after 302.641 s" in why
    assert "3.93 GB of temporary data" in why


@pytest.mark.parametrize("temp, expected", [
    ({"outcome": "error", "sqlstate": "53400", "seconds": 75.9}, True),     # the limit stopped it
    ({"outcome": "completed", "sqlstate": None, "seconds": 280.0}, False),  # the whole sort finished: not stopped
])
def test_only_the_limit_error_is_enforced_and_a_finished_sort_is_not(tmp_path, temp, expected):
    assert fault(tmp_path)._limit_tests(state(temp))["temp_limit_enforced"] is expected


def test_limit_test_1_ended_by_another_error_is_not_measured_with_the_error(tmp_path):
    f = fault(tmp_path)
    temp = {"outcome": "error", "sqlstate": "57014", "seconds": 120.0,
            "error": "canceling statement due to statement timeout"}
    out = f._limit_tests(state(temp))
    assert str(out["temp_limit_enforced"]) == str(NOT_MEASURED)
    assert "ended before reaching the temp_file_limit, by 57014" in f.ctx.not_measured["temp_limit_enforced"]


def test_the_reason_leaves_out_the_figure_it_cannot_count(tmp_path):
    f = fault(tmp_path)
    f._limit_tests(state(CANCELLED, closed=None))
    why = f.ctx.not_measured["temp_limit_enforced"]
    assert "cancelled after 302.641 s" in why and "GB" not in why


# --- fix 3: the temporary data is counted until the report sessions closed ------------------------------


def test_the_temporary_data_of_a_cancelled_report_is_counted_after_its_session_closed(tmp_path):
    f = fault(tmp_path)
    out = f._temp_written(state(CANCELLED))
    assert out["temp_gb_written"] == pytest.approx(RUN_81CF71 / GB, abs=1e-3)     # 3.933, not 0.0
    assert f.ctx.facts["temp_files_written"] == 4


@pytest.mark.parametrize("closed, reason", [
    (None, "no reading"),
    ({"error": "2 report session(s) still open 5 s after the stop", "sessions_open": 2,
      "temp_bytes": COUNTER, "temp_files": 148197}, "still open"),
    ({"error": "ConnectionResetError: lost"}, "lost"),
])
def test_without_a_reading_after_the_close_the_temporary_data_is_not_measured(tmp_path, closed, reason):
    f = fault(tmp_path)
    out = f._temp_written(state(CANCELLED, closed=closed))
    assert str(out["temp_gb_written"]) == str(NOT_MEASURED)
    why = f.ctx.not_measured["temp_gb_written"]
    assert "not read after the report sessions closed" in why and reason in why


def test_no_sample_while_the_reports_ran_is_not_measured(tmp_path):
    f = fault(tmp_path)
    out = f._temp_written({"samples": [], "closed_sample": {"temp_bytes": 5, "temp_files": 1}})
    assert str(out["temp_gb_written"]) == str(NOT_MEASURED)


class Sampler:
    """analytics_sample() as the adapter gives it: the report sessions still open, one per call."""

    def __init__(self, open_counts, fail=False):
        self.open_counts, self.fail, self.calls = list(open_counts), fail, 0

    async def analytics_sample(self):
        self.calls += 1
        if self.fail:
            raise ConnectionResetError("lost")
        n = self.open_counts[min(self.calls, len(self.open_counts)) - 1]
        return {"sessions_open": n, "temp_bytes": COUNTER + (RUN_81CF71 if n == 0 else 0), "temp_files": 148197}


def test_the_adapter_reads_the_counters_once_every_report_session_has_left(monkeypatch):
    monkeypatch.setattr(pga, "SERVER_GONE_PAUSE_S", 0.0)
    s = Sampler([3, 1, 0])
    got = asyncio.run(pga.AnalyticsMixin._closed_sample(s))
    assert s.calls == 3 and got["sessions_open"] == 0 and got["temp_bytes"] == COUNTER + RUN_81CF71
    assert "error" not in got


def test_sessions_that_do_not_leave_or_a_lost_sampler_give_no_reading(monkeypatch):
    monkeypatch.setattr(pga, "SERVER_GONE_PAUSE_S", 0.0)
    stuck = asyncio.run(pga.AnalyticsMixin._closed_sample(Sampler([2])))
    assert "2 report session(s) still open" in stuck["error"]
    lost = asyncio.run(pga.AnalyticsMixin._closed_sample(Sampler([0], fail=True)))
    assert lost == {"error": "ConnectionResetError: lost"}


def test_the_stop_keeps_the_reading_in_the_reports_state(monkeypatch):
    monkeypatch.setattr(pga, "SERVER_GONE_PAUSE_S", 0.0)
    reports = {"stopped": False}
    fake = SimpleNamespace(_report_tasks=(), _report_conns=[SimpleNamespace(is_closed=lambda: True)],
                           _report_stop=None, _reports=reports, _close_sampler=lambda: asyncio.sleep(0))
    fake._closed_sample = lambda: pga.AnalyticsMixin._closed_sample(Sampler([0]))
    out = asyncio.run(pga.AnalyticsMixin.stop_analytics(fake))
    assert out["stopped"] is True and reports["stopped"] is True
    assert reports["closed_sample"]["temp_bytes"] == COUNTER + RUN_81CF71


# --- fix 1: limit test 1 reaches 4 GB in far fewer rows -------------------------------------------------


def test_limit_test_1_rows_carry_500_characters_so_4_gb_comes_within_the_hold():
    """About 120 bytes of order line plus the pad, per row in the sort: with 50 characters the 1 GB of
    work_mem and the 4 GB limit took about 30 M rows (not reached in 302 s on 27 Nov 2026); with 500
    about 8 M rows, under a third."""
    assert f"repeat('x', {pga.LIMIT_TEMP_PAD})" in pga.LIMIT_TEMP_SQL and pga.LIMIT_TEMP_PAD == 500
    rows = lambda pad: (1 + 4) * GB / (120 + pad)            # noqa: E731 -- work_mem 1 GB, then 4 GB written
    assert rows(pga.LIMIT_TEMP_PAD) < rows(50) / 3.5
    assert "max_parallel_workers_per_gather" not in pga.LIMIT_TEMP_SQL      # set per transaction by the caller
