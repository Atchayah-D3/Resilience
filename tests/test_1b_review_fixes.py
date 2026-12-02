"""NL-N-I01b, three fixes from the review of run f1eebe (30 Nov 2026), 1b only. Each test fails on
the code before the fix:

  5  the full-table sessions start at different reports (staggered_reports): with every session at
     Q1 and no time limit, Q2 held both sessions that reached it and Q3 never started (q3 0/0)
  6  limit test 2 is NOT_APPLICABLE when its session turned its own time limit off: it was printed
     "enforced False (overrun 182.293 s)", judged against the role's 2 minutes that were not in force
  7  the helpers line names both server limits; 7 helpers at once, not 8, because max_worker_processes
     (8) also holds the other background workers (the logical replication launcher), which the run
     now records
"""

from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path
from typing import Any

from catalog.schema import load_scenario
from resilience_tests.adapters.postgresql import analytics as pga
from resilience_tests.adapters.postgresql.analytics import AnalyticsMixin, report_cycle
from resilience_tests.analysis.predicates import NOT_APPLICABLE, NOT_MEASURED
from resilience_tests.control.faults.analytics import (AnalyticsLoadFault, no_time_limit, worker_slot_text,
                                                       worker_slots)
from tests.test_analytics_tenant import all_accepted, rec, state, tenant_fault

CATALOG = Path(__file__).resolve().parents[1] / "catalog" / "NL"
RAN_S = 302.293            # run f1eebe: limit test 2, cancelled by the harness at the end of the hold


# --- 5: staggered reports ----------------------------------------------------------------------------

def test_each_full_table_session_starts_at_a_different_report():
    assert [report_cycle("full", k) for k in range(4)] == [("q1", "q2", "q3"), ("q2", "q3", "q1"),
                                                           ("q3", "q1", "q2"), ("q1", "q2", "q3")]
    assert report_cycle("full") == ("q1", "q2", "q3")              # 1a: every session at Q1, as before
    assert report_cycle("index", 2) == ("q4",)


def test_only_1b_staggers_its_reports():
    assert load_scenario(CATALOG / "NL-N-I01b.yaml").fault.analytics_load.staggered_reports is True
    assert load_scenario(CATALOG / "NL-N-I01a.yaml").fault.analytics_load.staggered_reports is False


def queries_run(first: str | None, start: int, n: int = 5) -> list[str]:
    """The queries a full-table session runs, in order, until n have run."""
    adapter = AnalyticsMixin()
    adapter._reports = {"failed_sessions": []}
    adapter._report_stop = asyncio.Event()
    ran: list[str] = []

    async def one_report(session, query, conn, extra, rng):
        ran.append(query)
        if len(ran) >= n:
            adapter._report_stop.set()
        return {"outcome": "completed"}
    adapter._one_report = one_report
    asyncio.run(adapter._run_session(3, "full", None, first, None, random.Random(0), start))
    return ran


def test_a_session_runs_its_limit_test_first_then_its_own_cycle():
    assert queries_run(None, 2) == ["q3", "q1", "q2", "q3", "q1"]                    # session 3 in 1b
    assert queries_run("limit_temp", 0) == ["limit_temp", "q1", "q2", "q3", "q1"]    # session 1 in 1b
    assert queries_run(None, 0) == ["q1", "q2", "q3", "q1", "q2"]                    # 1a, unchanged


# --- 6: limit test 2 when the session turned its own time limit off ------------------------------------

def timeout_state(own: dict[str, Any] | None, outcome: str = "cancelled", sqlstate: str | None = None,
                  seconds: float = RAN_S) -> dict[str, Any]:
    """Two report sessions; limit test 2 ran in session 2. `own`: session 2's change of its own
    statement_timeout (None: it changed nothing, as in 1a)."""
    overrides = [r for r in all_accepted(2) if not (r["session"] == 2 and r["setting"] == "statement_timeout")]
    if own is not None:
        overrides.append(rec(2, "statement_timeout", **own))
    timed = {"session": 2, "query": "limit_timeout", "outcome": outcome, "sqlstate": sqlstate, "seconds": seconds}
    return state(overrides=overrides, limit_tests={"limit_timeout": timed})


def test_limit_test_2_is_not_applicable_when_its_session_set_no_time_limit(tmp_path):
    f = tenant_fault(tmp_path)                                        # the role's limit: 2 min
    out = f._limit_tests(timeout_state({"answer": "accepted", "read_back": "0"}))
    assert out["statement_timeout_enforced"] is NOT_APPLICABLE       # before: False
    assert out["statement_timeout_overrun_s"] is NOT_APPLICABLE      # before: 182.293
    assert "session 2 set statement_timeout = 0 itself" in f.ctx.facts["limit_test_2_not_applicable"]


def test_limit_test_2_is_still_judged_against_the_role_when_the_session_changed_nothing(tmp_path):
    f = tenant_fault(tmp_path, settings=None)
    f._observed["role_statement_timeout"] = "2min"
    out = f._limit_tests(timeout_state(None))
    assert out["statement_timeout_enforced"] is False and out["statement_timeout_overrun_s"] == 182.293
    assert "limit_test_2_not_applicable" not in f.ctx.facts


def test_a_refused_change_leaves_the_roles_limit_in_force(tmp_path):
    f = tenant_fault(tmp_path)
    f._observed["role_statement_timeout"] = "2min"
    out = f._limit_tests(timeout_state({"answer": "refused", "sqlstate": "42501", "error": "permission denied"},
                                       outcome="error", sqlstate="57014", seconds=120.4))
    assert out["statement_timeout_enforced"] is True


def test_a_limit_the_session_set_itself_is_the_one_judged(tmp_path):
    f = tenant_fault(tmp_path)
    f._observed["role_statement_timeout"] = "2min"
    out = f._limit_tests(timeout_state({"answer": "accepted", "read_back": "10s"},
                                       outcome="error", sqlstate="57014", seconds=60.0))
    assert out["statement_timeout_enforced"] is False and out["statement_timeout_overrun_s"] == 50.0   # before: True


def test_no_answer_to_the_sessions_own_change_leaves_limit_test_2_unmeasured(tmp_path):
    f = tenant_fault(tmp_path)
    out = f._limit_tests(timeout_state({"answer": None, "error": "ConnectionDoesNotExistError: closed"}))
    assert out["statement_timeout_enforced"] is NOT_MEASURED
    assert "limit in force is unknown" in f.ctx.not_measured["statement_timeout_enforced"]


def test_zero_means_no_time_limit():
    assert all(no_time_limit(v) for v in ("0", "0ms", " 0 s", "0min"))
    assert not any(no_time_limit(v) for v in ("2min", "10s", "", None, "off"))


def summary(facts: dict[str, Any], measured: dict[str, Any]) -> str:
    analytics = {"by_kind": {}, "limit_tests": {"limit_timeout": {"outcome": "cancelled", "seconds": RAN_S}}}
    return "\n".join(AnalyticsLoadFault.summary_lines({"facts": {"analytics": analytics, **facts},
                                                       "measured": measured}))


def test_the_summary_says_not_applicable_instead_of_enforced_false():
    why = "not applicable: session 2 set statement_timeout = 0 itself (any login may), so no time limit was in force"
    text = summary({"limit_test_2_not_applicable": why}, {"statement_timeout_enforced": "NOT_APPLICABLE"})
    assert f"limit test 2 (statement_timeout): cancelled  after {RAN_S} s  -> {why}" in text
    assert "enforced" not in text.split("limit test 2")[1].splitlines()[0]
    text = summary({}, {"statement_timeout_enforced": False, "statement_timeout_overrun_s": 182.293})   # 1a
    assert "-> enforced False (overrun 182.293 s)" in text


# --- 7: both server limits on helpers, and the other background workers --------------------------------

F1EEBE_PEAK = {"helpers_total": 7, "helpers_all": 7, "other_workers": {"logical replication launcher": 1}}
OBSERVED = {"max_parallel_workers": "8", "max_worker_processes": "8"}


def test_the_worker_slots_are_read_where_the_report_helpers_were_most():
    samples = [{"helpers_total": 3, "helpers_all": 3, "other_workers": {}}, F1EEBE_PEAK,
               {"helpers_total": 7, "helpers_all": 7, "other_workers": {"x": 5}}]     # a later equal: not used
    assert worker_slots(samples, OBSERVED) == {"max_parallel_workers": 8, "max_worker_processes": 8,
                                               "report_helpers": 7, "server_helpers": 7,
                                               "other_workers": {"logical replication launcher": 1}}
    assert worker_slots([], OBSERVED) == {"max_parallel_workers": 8, "max_worker_processes": 8}


def test_the_line_names_the_limit_that_held_the_helpers():
    text = worker_slot_text(worker_slots([F1EEBE_PEAK], OBSERVED))
    assert "max_parallel_workers = 8 (helpers only), max_worker_processes = 8 (every background worker" in text
    assert ("other background workers held 1 (logical replication launcher 1), so at most 7 helpers could run "
            "(limit reached first: max_worker_processes)") in text


def test_no_claim_is_made_when_the_counts_do_not_add_up_or_were_not_read():
    odd = worker_slot_text(worker_slots([{**F1EEBE_PEAK, "other_workers": {"x": 3}}], OBSERVED))   # 8 - 3 < 7
    assert "which limit held is not claimed" in odd and "at most" not in odd
    unread = worker_slot_text(worker_slots([{"helpers_total": 7, "helpers_all": 7}], OBSERVED))
    assert "the other background workers were not recorded" in unread and "at most" not in unread


class SamplerConn:
    """The sampler connection: SAMPLE_SQL, and OTHER_WORKERS_SQL when asked."""

    def __init__(self) -> None:
        self.sql: list[str] = []

    def is_closed(self) -> bool:
        return False

    async def fetchval(self, sql: str, *args: Any, timeout: float | None = None) -> str:
        self.sql.append(sql)
        if sql == pga.OTHER_WORKERS_SQL:
            assert "logical replication launcher" not in args[0] and "parallel worker" in args[0]
            return json.dumps({"logical replication launcher": 1})
        return json.dumps({"sessions_open": 4, "sessions_active": 4, "helpers": {"11": 7}, "helpers_all": 7,
                           "temp_files": 0, "temp_bytes": 0})


def sample_with(count_workers: bool) -> tuple[dict[str, Any], SamplerConn]:
    adapter = AnalyticsMixin()
    conn = SamplerConn()
    adapter._sample_conn = conn
    adapter._reports = {"stopped": False, "samples": [], "count_workers": count_workers}
    return asyncio.run(adapter.analytics_sample()), conn


def test_1b_samples_record_the_other_background_workers_and_1a_samples_do_not():
    sample, conn = sample_with(True)
    assert sample["other_workers"] == {"logical replication launcher": 1} and sample["helpers_total"] == 7
    sample, conn = sample_with(False)                     # 1a: one query per sample, as before
    assert "other_workers" not in sample and conn.sql == [pga.SAMPLE_SQL]


def test_1b_keeps_the_worker_slots_as_a_fact_and_1a_does_not(tmp_path):
    f = tenant_fault(tmp_path)
    asyncio.run(f._tenant_measures(state(samples=[F1EEBE_PEAK]), []))
    assert f.ctx.facts["worker_slots"]["other_workers"] == {"logical replication launcher": 1}
