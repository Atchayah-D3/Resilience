"""NL-N-I02, a connection-slot leak by one module (spec 010): the catalog rules, the refusal and slot
arithmetic, the fault's confirmation per run, the validity rules, and every judged measure with a
case that fails for the reason under test."""

from __future__ import annotations

import asyncio
import json
import re
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from catalog.schema import ConnectionLeak, Scenario, load_scenario
from resilience_tests.adapters.postgresql.leak import SAMPLE_SQL, LeakMixin, districts_of
from resilience_tests.adapters.postgresql.leak_storm import StormProcess, refusal_kind
from resilience_tests.analysis.predicates import NOT_APPLICABLE, NOT_MEASURED
from resilience_tests.analysis.threshold_eval import evaluate
from resilience_tests.control.faults import connection_leak as leak_mod
from resilience_tests.control.faults.base import PhaseAbort
from resilience_tests.control.faults.connection_leak import (CONTROL_FILE, PILOT_FILE, ConnectionLeakFault,
                                                             culprit_visible, idle_endings, pilot_identity,
                                                             pilot_ms_per_login, run_ms_per_login,
                                                             idle_session_timeout_s, journal_index, leak_timeout_s,
                                                             percentile_ratios, pilot_rate, pilot_rate_within,
                                                             pilot_should_stop, pilot_steps, refusals,
                                                             resumed_after_s, slot_figures, storm_refusals,
                                                             warehouse_rates)
from resilience_tests.execution.injectors.connection_leak import (choose_warehouse, confirm_leak, free_after_leak,
                                                                 split_cap, storm_cap, storm_processes)
from tests.test_leak_storm_schedule import fake_login, spin_login

CATALOG = Path(__file__).resolve().parents[1] / "catalog" / "NL"
S = int(1e9)

SETTINGS: dict[str, Any] = {
    "leak_login": "leaky_role", "probe_login": "harness", "max_connections": "100",
    "superuser_reserved_connections": "3", "reserved_connections": "0", "idle_in_transaction_session_timeout": "0",
    "idle_session_timeout": "0", "log_lock_waits": "off", "deadlock_timeout": "1s", "role_exists": "true",
    "role_can_login": "true", "role_superuser": "false", "role_connection_limit": "20",
    "role_idle_in_transaction_session_timeout": "60s", "role_idle_session_timeout": None,
    "role_statement_timeout": None, "role_lock_timeout": None, "probe_superuser": "false",
    "district_usage": "true", "district_select": "true", "district_update": "true", "cpu_cores": "8"}
LAYOUT = {"warehouses": 283, "active_warehouses": 4, "extra_warehouses": (5, 283)}


# --- the catalog -------------------------------------------------------------------------------------

def test_the_four_runs_are_catalogued_with_their_modes():
    modes = {x: load_scenario(CATALOG / f"NL-N-I02{x}.yaml").fault.connection_leak for x in "abcd"}
    assert modes["a"].mode == "idle" and modes["c"].mode == "storm"
    assert modes["b"].mode == modes["d"].mode == "open_transactions"
    assert modes["b"].warehouse == "active" and modes["d"].warehouse == "unused"
    accept = load_scenario(CATALOG / "NL-N-I02b.yaml").accept
    assert "other_clerks_rate_vs_control >= 0.95" in accept and "free_slots_min >= 1" in accept


def test_sessions_must_share_the_ten_districts_evenly():
    with pytest.raises(ValidationError, match="divide the 10 districts"):
        ConnectionLeak(mode="open_transactions", sessions=3)
    ConnectionLeak(mode="idle", sessions=3)                # only open transactions lock districts


def scenario_with(**fault: Any) -> dict[str, Any]:
    raw = load_scenario(CATALOG / "NL-N-I02c.yaml").model_dump(by_alias=True)
    raw["fault"].update(fault)
    return raw


def test_a_storm_must_last_exactly_its_fill_and_levels():
    with pytest.raises(ValidationError, match="must be storm_fill_s"):
        Scenario.model_validate(scenario_with(duration=300))


def test_the_leak_needs_its_capability_and_login():
    raw = scenario_with()
    raw["needs_infra"] = []
    with pytest.raises(ValidationError, match=r"needs_infra: \[leak_login\]"):
        Scenario.model_validate(raw)


# --- the engine's arithmetic ---------------------------------------------------------------------------

@pytest.mark.parametrize("sqlstate, message, kind", [
    ("53300", 'too many connections for role "leaky_role"', "role_limit"),
    ("53300", "sorry, too many clients already", "server_full"),
    ("53300", "remaining connection slots are reserved for roles with the SUPERUSER attribute", "reserved"),
    ("28P01", "password authentication failed", "other"),
])
def test_the_message_tells_the_role_limit_from_a_full_server(sqlstate, message, kind):
    assert refusal_kind(sqlstate, message) == kind


def test_five_sessions_lock_two_districts_each_and_all_ten_together():
    shares = [districts_of(i, 5) for i in range(1, 6)]
    assert shares[0] == [1, 2] and shares[4] == [9, 10]
    assert sorted(d for s in shares for d in s) == list(range(1, 11))


def test_the_free_slots_count_the_whole_limit_and_the_probe():
    assert free_after_leak({"usable": 97, "client_backends": 70}, 20) == 6
    assert storm_cap(6) == 4 and storm_cap(2) == 1


def test_the_locked_warehouse_is_the_highest_active_one_and_the_control_the_first_unused():
    assert choose_warehouse(ConnectionLeak(mode="open_transactions"), LAYOUT) == 4
    assert choose_warehouse(ConnectionLeak(mode="open_transactions", warehouse="unused"), LAYOUT) == 5
    assert choose_warehouse(ConnectionLeak(mode="open_transactions", warehouse="unused"),
                            {"warehouses": 4, "active_warehouses": 4, "extra_warehouses": None}) is None


@pytest.mark.parametrize("timeout, server, expected", [("60s", "0", 60.0), (None, "30s", 30.0), ("0", "30s", None),
                                                       (None, "0", None)])
def test_the_leak_logins_own_timeout_wins_over_the_servers(timeout, server, expected):
    settings = {"role_idle_in_transaction_session_timeout": timeout, "idle_in_transaction_session_timeout": server}
    assert leak_timeout_s(settings) == expected


# --- the fault's confirmation -------------------------------------------------------------------------

def idle_state(opened: int = 20, attempts: int = 30) -> dict[str, Any]:
    return {"started": True, "limit": 20, "opened": opened, "attempts": [{"outcome": "x"}] * attempts}


def test_2a_is_confirmed_when_the_limit_filled_and_every_attempt_was_made():
    plan = ConnectionLeak(mode="idle")
    assert confirm_leak(idle_state(), plan)["fault_confirmed"] is True
    assert confirm_leak(idle_state(opened=19), plan)["fault_confirmed"] is False
    assert confirm_leak(idle_state(attempts=25), plan)["fault_confirmed"] is False
    assert confirm_leak({"started": False}, plan)["fault_confirmed"] is None


def leak_entry(pid: int, state: str = "idle in transaction", rows: bool = True, role: str = "leaky_role") -> dict[str, Any]:
    return {"pid": pid, "role": role, "state": state, "xid": True, "rows": rows}


def ot_state(at_s: float = 1.0, blocked: int = 3, sessions: int = 5, rows: bool = True) -> dict[str, Any]:
    leaked = [{"pid": 100 + i, "xid": str(900 + i), "idle_mono_ns": 0} for i in range(sessions)]
    sample = {"t_mono_ns": int(at_s * S), "leak": [leak_entry(100 + i, rows=rows) for i in range(sessions)],
              "blocked": blocked}
    return {"started": True, "limit": 20, "opened": sessions, "started_mono_ns": 0, "leaked": leaked,
            "samples": [sample]}


def test_2b_is_confirmed_within_10_s_by_held_rows_and_a_blocked_clerk():
    plan = ConnectionLeak(mode="open_transactions")
    assert confirm_leak(ot_state(), plan)["fault_confirmed"] is True
    assert confirm_leak(ot_state(blocked=0), plan)["fault_confirmed"] is False            # nobody waited
    assert confirm_leak(ot_state(at_s=12.0), plan)["fault_confirmed"] is False           # seen too late
    assert confirm_leak(ot_state(rows=False), plan)["fault_confirmed"] is False          # no row lock held
    assert confirm_leak(ot_state(sessions=4), plan)["fault_confirmed"] is False


def test_the_control_run_needs_no_blocked_clerk():
    plan = ConnectionLeak(mode="open_transactions", warehouse="unused")
    assert confirm_leak(ot_state(blocked=0), plan)["fault_confirmed"] is True


def level(i: int, due: int, skipped: int = 0, seconds: float = 10.0, target: float = 10.0, **extra: Any) -> dict[str, Any]:
    return {"level": i, "rate_target": target, "started_mono_ns": 0, "ended_mono_ns": int(seconds * S),
            "due": due, "skipped": skipped, **extra}


def test_2c_is_confirmed_only_when_every_level_reached_90_percent_of_its_rate():
    plan = ConnectionLeak(mode="storm")
    good = {"started": True, "limit": 20, "opened": 20, "storm": {"levels": [level(i, 95) for i in range(3)]}}
    out = confirm_leak(good, plan)
    assert out["fault_confirmed"] is True and out["rate_reached"] == [0.95, 0.95, 0.95]
    slow = {**good, "storm": {"levels": [level(0, 95), level(1, 100, skipped=20), level(2, 95)]}}
    assert confirm_leak(slow, plan)["fault_confirmed"] is False                       # 80 of 100 started
    short = {**good, "storm": {"levels": [level(0, 95), level(1, 95)]}}
    assert confirm_leak(short, plan)["fault_confirmed"] is False


# --- the judged figures ---------------------------------------------------------------------------------

def test_only_the_roles_own_refusal_is_right():
    attempts = [{"outcome": "opened"}] * 20 + [
        {"outcome": "refused", "kind": "role_limit", "seconds": 0.02},
        {"outcome": "refused", "kind": "server_full", "seconds": 0.01},        # the server was full: wrong
        {"outcome": "error", "kind": "other", "seconds": 10.0}]                  # no answer: wrong, and slow
    assert refusals(attempts) == (2, 2, 10.0)
    assert refusals([{"outcome": "refused", "kind": "role_limit", "seconds": 0.03}]) == (1, 0, 0.03)


def test_the_storm_counts_an_opened_login_past_the_limit_as_wrong():
    levels = [{"refused": {"role_limit": 100}, "errors": 0, "opened": 0, "attempts": 100, "max_s": 0.2},
              {"refused": {"role_limit": 50, "reserved": 2}, "errors": 1, "opened": 1, "attempts": 54, "max_s": 1.4}]
    assert storm_refusals(levels) == (152, 4, 1.4)


def test_slots_count_samples_above_the_limit_and_the_fewest_free():
    samples = [{"leak_sessions": 20, "free": 6, "blocked": 0}, {"leak_sessions": 21, "free": 0, "blocked": 2}]
    assert slot_figures(samples, 20) == {"leak_sessions_max": 21, "free_slots_min": 0, "clerks_blocked_max": 2,
                                         "leak_over_limit": 1}
    assert slot_figures([], 20) == {}


def test_the_waiting_count_takes_those_queued_behind_the_first_waiters(tmp_path):
    # 2b on 7 Dec 2026: 16 clerks waited, but only 4 directly on a leaked session; the rest queued on
    # those 4's tuple locks, so "most blocked at once: 4" alone hid three quarters of the wait
    samples = [{"leak_sessions": 5, "free": 6, "blocked": 4, "waiting": 16},
               {"leak_sessions": 5, "free": 6, "blocked": 3, "waiting": 9}]
    figures = slot_figures(samples, 20)
    assert figures["clerks_blocked_max"] == 4 and figures["clerks_waiting_max"] == 16
    f = prepared(behaviour(tmp_path, "open_transactions"))
    out = f._slots([{"leak_sessions": 5, "free": 6, "blocked": 4}])             # a sample without the count
    assert out["clerks_blocked_max"] == 4 and out["clerks_waiting_max"] is NOT_MEASURED
    assert "no count of the sessions waiting" in f.ctx.not_measured["clerks_waiting_max"]
    # one query: both counts from the same waits, pg_blocking_pids read once per waiting session
    assert SAMPLE_SQL.count("pg_blocking_pids(") == 1 and "'waiting'" in SAMPLE_SQL and "'blocked'" in SAMPLE_SQL


def test_the_culprit_must_show_its_role_and_in_2b_block_someone():
    ok = [{"leak": [leak_entry(1, "idle"), {"pid": 2, "role": None, "state": None}], "blocked": 0}]
    assert culprit_visible(ok, "leaky_role", needs_blocker=False) == (True, None)
    assert culprit_visible(ok, "leaky_role", needs_blocker=True)[0] is False
    hidden = [{"leak": [leak_entry(1, "idle", role="someone_else")], "blocked": 0}]
    assert culprit_visible(hidden, "leaky_role", needs_blocker=False)[0] is False
    assert culprit_visible([{"leak": [], "blocked": 0}], "leaky_role", needs_blocker=False)[0] is False


def test_the_pilot_keeps_the_fastest_rate_below_80_percent_cpu_with_only_right_refusals():
    steps = [{"in_flight": 1, "rate_per_s": 60, "cpu_busy_pct": 30, "wrong": 0},
             {"in_flight": 2, "rate_per_s": 110, "cpu_busy_pct": 70, "wrong": 0},
             {"in_flight": 3, "rate_per_s": 150, "cpu_busy_pct": 85, "wrong": 0},
             {"in_flight": 4, "rate_per_s": 160, "cpu_busy_pct": 50, "wrong": 2}]
    assert pilot_rate(steps)["rate_per_s"] == 110
    assert pilot_rate([{"in_flight": 1, "rate_per_s": 10, "cpu_busy_pct": 95, "wrong": 0}]) is None


# the 10 Dec 2026 pilot on e2-u22-3 (its first 6 of 72 steps): only the first stayed under 80% of a core
PILOT_10_DEC_STEPS = [{"in_flight": n, "rate_per_s": r, "cpu_busy_pct": c, "wrong": 0} for n, r, c in
                      [(1, 233.66, 51.0), (2, 363.26, 80.7), (3, 402.97, 86.5), (4, 433.94, 90.6), (5, 447.09, 92.4),
                       (6, 440.86, 93.5)]]


def test_the_pilot_stops_after_three_steps_in_a_row_that_cannot_set_the_rate():
    steps = PILOT_10_DEC_STEPS
    assert not pilot_should_stop(steps[:1]) and not pilot_should_stop(steps[:3])     # 2 over the limit: go on
    assert pilot_should_stop(steps[:4])                                              # 3 over: stop after 40 s
    assert pilot_rate(steps[:4])["rate_per_s"] == 233.66                             # the same answer as all 72
    noisy = [steps[0], steps[1], {**steps[2], "cpu_busy_pct": 70.0}, steps[3], steps[4]]
    assert not pilot_should_stop(noisy)              # one reading back under the limit starts the count again
    wrong = [{**s, "cpu_busy_pct": 40.0, "wrong": 1} for s in steps[:3]]
    assert pilot_should_stop(wrong)                  # wrong refusals cannot set the rate either


def test_the_storm_has_one_process_per_harness_cpu_but_one_and_shares_the_cap():
    # e2-u22-3: 4 CPUs on the harness VM, 6 slots free once the leak is full: 4 attempts in flight
    # each process gets 2 in flight: one at the pilot's rate, one spare (12 Dec 2026: 2 + 1 + 1 reached 79%)
    assert storm_processes(4, 4) == 2 and split_cap(4, 2) == [2, 2]
    assert storm_processes(4, 6) == 3 and split_cap(6, 3) == [2, 2, 2]
    assert storm_processes(4, 2) == 1 and storm_processes(4, 1) == 1 and split_cap(1, 1) == [1]
    assert storm_processes(8, 4) == 2 and storm_processes(1, 4) == 1 and storm_processes(2, 72) == 1
    assert storm_processes(4, 72) == 3 and split_cap(72, 3) == [24, 24, 24]        # the quiet pilot


def test_the_pilot_measures_each_process_count_then_more_in_flight_each():
    assert pilot_steps(3, 72)[:5] == [(1, 1), (2, 1), (3, 1), (3, 2), (3, 3)] and pilot_steps(3, 72)[-1] == (3, 24)
    assert pilot_steps(3, 4) == [(1, 1), (2, 1), (3, 1)]                    # with the common workload connected


# the 8 Dec 2026 pilot on e2-u22-3: the best rate needed 8 attempts in flight
PILOT_8_DEC = {"max_rate_per_s": 459.53, "in_flight": 8, "cpu_busy_pct": 42.7, "cpu_measure": "process", "steps": [
    {"in_flight": n, "rate_per_s": r, "cpu_busy_pct": c, "wrong": 0} for n, r, c in
    [(1, 182.62, 32.6), (2, 325.37, 38.3), (3, 386.3, 39.7), (4, 401.43, 41.4), (5, 424.54, 41.4),
     (6, 437.49, 42.1), (7, 449.68, 44.4), (8, 459.53, 42.7)]]}


def test_the_storms_100_percent_is_the_pilots_rate_with_no_more_in_flight_than_the_run_may_have():
    assert pilot_rate_within(PILOT_8_DEC, 5)["rate_per_s"] == 424.54
    assert pilot_rate_within(PILOT_8_DEC, 4)["rate_per_s"] == 401.43
    assert pilot_rate_within(PILOT_8_DEC, 8)["rate_per_s"] == 459.53
    assert pilot_rate_within(PILOT_8_DEC, 30)["rate_per_s"] == 459.53     # more room than the pilot had
    assert pilot_rate_within(PILOT_8_DEC, 0) is None
    busy = {"steps": [{"in_flight": 1, "rate_per_s": 100, "cpu_busy_pct": 30, "wrong": 0},
                      {"in_flight": 2, "rate_per_s": 180, "cpu_busy_pct": 90, "wrong": 0}]}
    assert pilot_rate_within(busy, 2)["rate_per_s"] == 100                  # the 80% CPU rule still applies


# a pilot with storm processes (rates as 3 x the 11 Dec one-process step; 2 in flight each over 80%)
PILOT_3 = {"max_rate_per_s": 690.0, "in_flight": 3, "processes": 3, "per_process": 1, "cpu_measure": "process",
           "steps": [{"processes": n, "per_process": k, "in_flight": n * k, "rate_per_s": r, "cpu_busy_pct": c,
                      "wrong": 0} for n, k, r, c in [(1, 1, 234.0, 51.0), (2, 1, 466.0, 53.0), (3, 1, 690.0, 56.0),
                                                     (3, 2, 1120.0, 85.0)]]}


def test_the_storms_100_percent_is_the_pilots_step_with_the_runs_own_processes():
    assert pilot_rate_within(PILOT_3, 4, processes=3, per_process=1)["rate_per_s"] == 690.0
    assert pilot_rate_within(PILOT_3, 2, processes=2, per_process=1)["rate_per_s"] == 466.0
    assert pilot_rate_within(PILOT_3, 4, processes=4, per_process=1) is None       # never measured with 4
    assert pilot_rate_within(PILOT_8_DEC, 5, processes=3, per_process=1) is None   # an older one-process pilot
    assert pilot_rate_within({**PILOT_3, "steps": [{**s, "cpu_busy_pct": 30.0} for s in PILOT_3["steps"]]}, 6,
                             processes=3, per_process=1)["rate_per_s"] == 690.0    # 2 each: more than a share of 1


# --- journals: the clerks per warehouse ---------------------------------------------------------------

LEAK_WALL = 1_000.0


def write_journals(run_dir: Path, rows: list[tuple[str, int, float, float]]) -> None:
    """rows: (type, home warehouse, started, acknowledged) wall times."""
    with (run_dir / "marker.0.jrnl").open("w") as m, (run_dir / "acked.0.jrnl").open("w") as a:
        for i, (kind, w, t_pre, t_ack) in enumerate(rows):
            m.write(json.dumps({"seq": i, "uuid": f"u{i}", "t_pre": t_pre, "type": kind}) + "\n")
            a.write(json.dumps({"uuid": f"u{i}", "t_ack": t_ack, "w": w, "d": 1}) + "\n")
        m.write(json.dumps({"seq": 9999, "uuid": "d1", "t_pre": LEAK_WALL + 1, "type": "delivery"}) + "\n")
        a.write(json.dumps({"uuid": "d1", "t_ack": LEAK_WALL + 2}) + "\n")


def clerk_rows(locked: int = 4, resume_at: float | None = 61.0, others_per_s: int = 10, seconds: int = 60) -> list[Any]:
    rows = []
    for t in range(seconds):
        for w in range(1, 5):
            if w == locked:
                continue
            rows += [("new_order", w, LEAK_WALL + t, LEAK_WALL + t + 0.01)] * (others_per_s // 2)
            rows += [("payment", w, LEAK_WALL + t, LEAK_WALL + t + 0.01)] * (others_per_s // 2)
    rows.append(("payment", locked, LEAK_WALL - 0.5, LEAK_WALL - 0.4))        # before the leak: not a resume
    if resume_at is not None:
        rows.append(("new_order", locked, LEAK_WALL + 5.0, LEAK_WALL + resume_at))
    return rows


def test_the_journals_give_each_warehouses_rate_and_when_the_locked_one_resumed(tmp_path):
    write_journals(tmp_path, clerk_rows())
    started, acked = journal_index(tmp_path, LEAK_WALL - 30)
    assert "d1" not in started                                                 # Delivery is not split by warehouse
    rates = warehouse_rates(acked, LEAK_WALL, LEAK_WALL + 60)
    assert rates[1] == rates[2] == rates[3] == 10.0 and 4 not in rates
    assert resumed_after_s(started, acked, 4, LEAK_WALL) == 61.0
    assert resumed_after_s(started, acked, 7, LEAK_WALL) is None


# --- the behaviour --------------------------------------------------------------------------------------

class Stream:
    def __init__(self) -> None:
        self.events: list[Any] = []

    def emit(self, source: str, kind: str, **data: Any) -> None:
        self.events.append((source, kind, data))


class Adapter:
    def __init__(self, settings: dict[str, Any] | None = None, slots: dict[str, int] | None = None,
                 layout: dict[str, Any] | None = None, status: dict[str, str | None] | None = None,
                 state: dict[str, Any] | None = None) -> None:
        self.settings = dict(settings or SETTINGS)
        self.slots = slots or {"usable": 97, "client_backends": 70}
        self.layout = LAYOUT if layout is None else layout
        self.status = status
        self.state = state or {"started": False}

    async def observe_leak_settings(self, login: str = "leak") -> dict[str, Any]:
        self.login = login
        return dict(self.settings)

    async def leak_slots(self) -> dict[str, int]:
        return dict(self.slots)

    def idle_session_timeout_log_patterns(self):
        return (r"terminating connection due to idle-session timeout",)

    def tpcc_layout(self) -> dict[str, Any]:
        return dict(self.layout)

    async def leaked_xact_status(self, xids):
        return {x: (self.status or {}).get(x, "aborted") for x in xids}

    def idle_timeout_log_patterns(self):
        return (r"terminating connection due to idle-in-transaction timeout",)

    def crash_restart_log_patterns(self):
        return (r"server process \(PID \d+\) was terminated by signal",)

    async def leak_state(self) -> dict[str, Any]:
        return dict(self.state)

    async def revert_leak(self) -> dict[str, Any]:
        return {"sessions_remaining": 0}

    async def leak_leftovers(self) -> dict[str, Any]:
        return {"sessions": 0}

    def leak_client_versions(self) -> dict[str, str]:
        return dict(CLIENT)


CLIENT = {"python": "3.11.9", "driver": "asyncpg 0.30.0", "openssl": "OpenSSL 3.0.13"}


def identity(**changed: Any) -> dict[str, Any]:
    """The pilot identity this test target has (SETTINGS, CLIENT), with `changed` keys replaced."""
    return {**pilot_identity(SETTINGS, CLIENT), **changed}


def ctx(tmp_path: Path, mode: str = "idle", adapter: Adapter | None = None, **plan: Any) -> Any:
    leak = ConnectionLeak(mode=mode, **plan)
    duration = leak.storm_duration_s() if mode == "storm" else (180.0 if mode == "open_transactions" else 600.0)
    fault = SimpleNamespace(connection_leak=leak, duration=duration, type="connection_leak")
    scenario = SimpleNamespace(fault=fault, workload=SimpleNamespace(rate_tps=1500.0, concurrency=64), repeat=None,
                               measure=[])
    run_dir = tmp_path / "run-1"
    run_dir.mkdir(exist_ok=True)
    return SimpleNamespace(scenario=scenario, facts={}, not_measured={}, disclosures=[], run_dir=run_dir,
                           baseline=SimpleNamespace(tps=1490.0, p99_ms=10.0), adapter=adapter or Adapter(),
                           phase_timeout_s=lambda phase: 300.0, attached_rate_tps=1500.0, t0_ns=100 * S,
                           node=SimpleNamespace(name="shaktidb-standalone"), stream=Stream(),
                           emit=lambda kind, **data: None)


def behaviour(tmp_path: Path, mode: str = "idle", adapter: Adapter | None = None, **plan: Any) -> ConnectionLeakFault:
    f = ConnectionLeakFault(ctx(tmp_path, mode, adapter, **plan))
    asyncio.run(f.observe_settings())
    return f


@pytest.mark.parametrize("change, message", [
    ({"role_exists": "false"}, "does not exist on the target or cannot log in"),
    ({"role_superuser": "true"}, "a superuser ignores CONNECTION LIMIT"),
    ({"role_connection_limit": "-1"}, "has no connection limit"),
    ({"probe_superuser": "true"}, "could use the slots kept for superusers"),
    ({"probe_superuser": None}, "could use the slots kept for superusers"),
])
def test_a_target_where_the_test_cannot_be_valid_is_refused_at_init(tmp_path, change, message):
    with pytest.raises(PhaseAbort, match=message):
        behaviour(tmp_path, adapter=Adapter({**SETTINGS, **change}))


def test_open_transactions_need_the_district_rights(tmp_path):
    with pytest.raises(PhaseAbort, match="lacks UPDATE on resilience_tpcc.district"):
        behaviour(tmp_path, "open_transactions", Adapter({**SETTINGS, "district_update": "false"}))
    behaviour(tmp_path, "idle", Adapter({**SETTINGS, "district_update": "false"}))      # 2a touches no rows


def test_no_timeout_for_the_leak_login_makes_2b_a_finding(tmp_path):
    f = behaviour(tmp_path, "open_transactions", Adapter({**SETTINGS, "role_idle_in_transaction_session_timeout": "0"}))
    assert "recorded as a finding" in f.ctx.facts["leak_timeout_off"]


def test_too_few_free_slots_make_the_run_invalid_before_the_fault(tmp_path):
    f = behaviour(tmp_path, adapter=Adapter(slots={"usable": 97, "client_backends": 72}))      # 97 - 72 - 20 - 1 = 4
    with pytest.raises(PhaseAbort, match="leaves 4 free, fewer than 5"):
        asyncio.run(f.before_inject())
    f = behaviour(tmp_path, adapter=Adapter(slots={"usable": 97, "client_backends": 71}))
    asyncio.run(f.before_inject())
    assert f.ctx.facts["leak_budget"]["free_after_leak"] == 5


def test_a_baseline_below_the_planned_rate_makes_the_run_invalid(tmp_path):
    f = behaviour(tmp_path)
    f.ctx.baseline = SimpleNamespace(tps=1400.0, p99_ms=10.0)
    with pytest.raises(PhaseAbort, match="below 95% of the planned 1500"):
        asyncio.run(f.before_inject())


@pytest.mark.parametrize("layout, message", [
    ({"warehouses": 283, "active_warehouses": 1, "extra_warehouses": (2, 283)}, "fewer than 2 no clerks"),
    ({"warehouses": 283, "active_warehouses": 3, "extra_warehouses": (4, 283)}, "more than 20% of max_connections"),
])
def test_2b_needs_other_clerks_and_few_enough_on_the_locked_warehouse(tmp_path, layout, message):
    f = behaviour(tmp_path, "open_transactions", Adapter(layout=layout))
    with pytest.raises(PhaseAbort, match=message):
        asyncio.run(f.before_inject())


def test_the_control_run_needs_a_warehouse_no_clerk_uses(tmp_path):
    f = behaviour(tmp_path, "open_transactions", Adapter(layout={"warehouses": 4, "active_warehouses": 4}),
                  warehouse="unused")
    with pytest.raises(PhaseAbort, match="no unused warehouse"):
        asyncio.run(f.before_inject())


def test_the_storm_needs_its_pilot(tmp_path):
    f = behaviour(tmp_path, "storm")
    with pytest.raises(PhaseAbort, match="no storm pilot"):
        asyncio.run(f.before_inject())
    (f.ctx.run_dir.parent / PILOT_FILE).write_text(json.dumps({"shaktidb-standalone": {
        "max_rate_per_s": 120, "cpu_measure": "process", **identity()}}))
    asyncio.run(f.before_inject())
    assert f._pilot["max_rate_per_s"] == 120


@pytest.mark.parametrize("changed, message", [
    ({"pilot_version": None}, "pilot_version None then, 2 now"),                       # a pilot from before 13 Dec 2026
    ({"harness_host": "another-vm"}, "harness_host 'another-vm' then"),
    ({"harness_cpus": -1}, "harness_cpus -1 then"),
    ({"cpu_model": "another CPU"}, "cpu_model 'another CPU' then"),                   # the VM moved to other hardware
    ({"python": "3.10.0"}, "python '3.10.0' then, '3.11.9' now"),                     # the harness's login software
    ({"openssl": "OpenSSL 1.1.1"}, "openssl 'OpenSSL 1.1.1' then"),
    ({"server_version": "17.10"}, "server_version '17.10' then"),                     # the server's side of a login
    ({"password_encryption": "md5"}, "password_encryption 'md5' then"),
])
def test_a_pilot_measured_with_anything_its_rate_depends_on_different_is_refused(tmp_path, changed, message):
    f = behaviour(tmp_path, "storm")
    pilot = {"max_rate_per_s": 120, "cpu_measure": "process", **identity(**changed)}
    (f.ctx.run_dir.parent / PILOT_FILE).write_text(json.dumps({"shaktidb-standalone": pilot}))
    with pytest.raises(PhaseAbort, match=re.escape(message)):
        asyncio.run(f.before_inject())
    assert list(f.ctx.facts["leak_pilot_changed"]) == list(changed)


def test_a_pilot_that_measured_the_whole_hosts_cpu_is_refused(tmp_path):
    # the pilots before 10 Dec 2026 read /proc/stat for the whole host: 41% there while one core was full
    f = behaviour(tmp_path, "storm")
    (f.ctx.run_dir.parent / PILOT_FILE).write_text(json.dumps({"shaktidb-standalone": {"max_rate_per_s": 120}}))
    with pytest.raises(PhaseAbort, match="measured the whole harness host's CPU"):
        asyncio.run(f.before_inject())


def storm_ready(tmp_path: Path, pilot: dict[str, Any] = PILOT_8_DEC) -> ConnectionLeakFault:
    f = behaviour(tmp_path, "storm", StormAdapter(), storm_fill_s=0.01, storm_level_s=0.01)
    (f.ctx.run_dir.parent / PILOT_FILE).write_text(json.dumps({"shaktidb-standalone": {**pilot, **identity()}}))
    asyncio.run(f.before_inject())
    return f


class StormAdapter(Adapter):
    def __init__(self) -> None:
        super().__init__()
        self.rates: list[float] = []

    async def set_storm_rate(self, rate: float, level: int) -> None:
        self.rates.append(rate)


def test_the_storm_levels_are_shares_of_the_pilots_rate_at_the_runs_own_cap(tmp_path):
    f = storm_ready(tmp_path)
    asyncio.run(f.after_inject({"in_flight_cap": 5, "login": "leaky_role", "application_name": "resilience-leak"}))
    # one process with 5 in flight: the pilot's step with 4 (one spare), never 5 or the pilot's best 8
    assert f.ctx.facts["storm_max"]["rate_per_s"] == 401.43 and f.ctx.facts["storm_max"]["run_cap"] == 5
    assert any("the pilot's rate with 4 attempts in flight" in d for d in f.ctx.disclosures)
    # what 100% means: the harness's most, not the database's limit
    assert any("not a limit of the database" in d and f"on {identity()['harness_host']}" in d
               for d in f.ctx.disclosures)
    window = SimpleNamespace(tps=1490.0, p99_ms=10.0)
    f.ctx.open_load_window = lambda: None
    f.ctx.close_load_window = lambda: window
    f.ctx.emit = lambda *a, **k: None
    f.ctx.set_t1 = lambda ns: setattr(f.ctx, "t1_ns", ns)
    f.ctx.mark_fault_reverted = lambda entry, released: None

    async def revert_fault():
        return None, True
    f.ctx.revert_fault = revert_fault
    asyncio.run(f.hold_and_release())
    # 25%, 50%, 100% of 401.43 (4 in flight), never of the pilot's 459.53 (8 in flight); then 0
    assert f.ctx.adapter.rates == [round(share * 401.43, 3) for share in (0.25, 0.5, 1.0)] + [0.0]


def busy_levels(f: ConnectionLeakFault, *cpu: Any) -> None:
    f.ctx.facts["storm_levels"] = [{"level": i, "storm_proc_cpu_pct_mean": c} for i, c in enumerate(cpu)]


def test_a_storm_level_whose_own_process_was_busy_or_not_measured_makes_the_run_invalid(tmp_path):
    f = behaviour(tmp_path, "storm")
    busy_levels(f, 27.0, 52.0, 79.9)
    assert f.run_invalid({"fault_confirmed": True}) is None
    busy_levels(f, 27.0, 52.0, 80.0)                          # as the main loop was at level 3 on 9 Dec: 90%
    why = f.run_invalid({"fault_confirmed": True})
    assert why and "storm process was busy or not measured (level 2: 80.0%" in why
    busy_levels(f, 27.0, None, 40.0)
    assert "level 1: None%" in (f.run_invalid({"fault_confirmed": True}) or "")
    busy_levels(f, 27.0, 90.0, 95.0)                          # busy explains a shortfall too: said first
    assert "storm process was busy" in (f.run_invalid({"fault_confirmed": False}) or "")
    f.ctx.facts["storm_levels"] = []
    assert f.run_invalid({"fault_confirmed": True}) is None


def test_a_cap_below_every_pilot_step_makes_the_storm_invalid(tmp_path):
    f = storm_ready(tmp_path, {"max_rate_per_s": 300.0, "in_flight": 3, "cpu_measure": "process",
                               "steps": [{"in_flight": 3, "rate_per_s": 300.0, "cpu_busy_pct": 40, "wrong": 0}]})
    with pytest.raises(PhaseAbort, match=r"at most \[2\] attempts in flight \(2 in all\), and the pilot has no usable "
                                         r"step with 1 process"):
        asyncio.run(f.after_inject({"in_flight_cap": 2, "login": "leaky_role", "application_name": "resilience-leak"}))


STORM_2 = {"in_flight_cap": 4, "storm_caps": [2, 2], "storm_pids": [11, 12], "harness_cpus": 4,
           "login": "leaky_role", "application_name": "resilience-leak"}


def test_the_storm_runs_its_processes_at_the_pilots_rate_for_as_many_with_one_spare_each(tmp_path):
    f = storm_ready(tmp_path, PILOT_3)
    asyncio.run(f.after_inject(STORM_2))
    m = f.ctx.facts["storm_max"]
    # 2 in flight each, but the pilot's step with 1 each: the second is the spare
    assert (m["rate_per_s"], m["processes"], m["per_process"], m["caps"]) == (466.0, 2, 1, [2, 2])
    assert m["pilot_ms_per_login"] == round(53.0 / 100 / 233.0 * 1000, 3)
    assert any("made by 2 harness processes of their own (one per harness CPU but 1, as many as can each have a spare "
               "attempt in flight: 4 CPUs; at most [2, 2] in flight each, 1 at the pilot's rate" in d
               for d in f.ctx.disclosures)
    assert any("The storm's 100% is the most 2 harness processes could send" in d for d in f.ctx.disclosures)
    f = storm_ready(tmp_path, PILOT_8_DEC)              # a one-process pilot cannot set a two-process storm
    with pytest.raises(PhaseAbort, match="no usable step with 2 process"):
        asyncio.run(f.after_inject(STORM_2))


def test_the_cpu_per_login_of_the_pilot_and_of_a_run():
    # 12 Dec 2026 pilot: 3 processes x 1 at 674.35/s, each about 50% of a core: 2.23 ms of CPU per login
    step = {"processes": 3, "per_process": 1, "rate_per_s": 674.35, "cpu_each_pct": [50.2, 49.9, 50.4]}
    assert pilot_ms_per_login(step) == 2.232
    assert pilot_ms_per_login({"processes": 1, "rate_per_s": 233.74, "cpu_busy_pct": 50.7}) == 2.169
    # its run, top level: 3 processes at 63.5, 44.5 and 44.5% for 180 s, 95,887 logins: 2.86 ms each
    assert run_ms_per_login([63.5, 44.5, 44.5], 180.0, 95887) == 2.863
    assert run_ms_per_login([63.5, None], 180.0, 100) is None and run_ms_per_login([], 180.0, 100) is None


def test_storm_logins_much_cheaper_than_the_pilots_make_the_run_invalid(tmp_path):
    # the harness got faster since the pilot (new software, other hardware, quieter neighbours): the saved
    # pilot understates what it can send, the storm was weaker than its 100% -- an easier pass, unless caught
    f = behaviour(tmp_path, "storm")
    storm_table(f, storm_cpu_ms_per_login=2.9)
    f._storm_max = {"processes": 3, "pilot_ms_per_login": 2.234}
    assert f.run_invalid({"fault_confirmed": True}) is None                   # costlier: the 90% rule's job
    assert f.ctx.facts["storm_login_cost"] == {"pilot_ms": 2.234, "run_ms": 2.9, "ratio": 1.298}
    storm_table(f, storm_cpu_ms_per_login=1.6)
    f._storm_max = {"processes": 3, "pilot_ms_per_login": 2.234}
    assert "the harness can now send more than the pilot measured" in (f.run_invalid({"fault_confirmed": True}) or "")
    storm_table(f, storm_cpu_ms_per_login=None)
    f._storm_max = {"processes": 3, "pilot_ms_per_login": 2.234}
    assert "could not be worked out" in (f.run_invalid({"fault_confirmed": True}) or "")


def storm_table(f: ConnectionLeakFault, **over: Any) -> None:
    f._storm_max = {"processes": 3}
    f.ctx.facts["storm_driver_load"] = "reported"
    f.ctx.facts["storm_levels"] = [{"level": i, "storm_proc_cpu_pct_mean": 50.0, "storm_processes": 3,
                                    "driver_loop_lag_max_s": 0.002, **over} for i in range(3)]


def test_a_level_short_of_storm_processes_or_with_a_late_workload_driver_makes_the_run_invalid(tmp_path):
    f = behaviour(tmp_path, "storm")
    storm_table(f)
    assert f.run_invalid({"fault_confirmed": True}) is None
    storm_table(f, storm_processes=2)                    # one process never got the level: part of its rate
    assert "ran on fewer than its 3 storm processes" in (f.run_invalid({"fault_confirmed": True}) or "")
    storm_table(f, driver_loop_lag_max_s=0.1)            # the clerks' starts were late: their p99 grew on the harness
    assert "workload driver's event loop ran late" in (f.run_invalid({"fault_confirmed": True}) or "")
    storm_table(f, driver_loop_lag_max_s=None)           # reported, but not seen in a level
    assert "ran late or was not measured" in (f.run_invalid({"fault_confirmed": True}) or "")
    f.ctx.facts["storm_driver_load"] = "not reported by this workload: not checked"
    assert f.run_invalid({"fault_confirmed": True}) is None


def test_each_storm_level_shows_its_p50_and_p95_against_the_baselines(tmp_path):
    # 11 Dec 2026: the baseline's p99 was 48.7 ms from a few slow seconds (p50 2.35 ms, p95 5.85 ms), so
    # "p99 <= 2x" allowed 97 ms; a level that doubled the typical transaction would still pass it
    base = SimpleNamespace(tps=1490.0, p99_ms=48.7, p50_ms=2.35, p95_ms=5.85, duration_s=600.0)
    level = SimpleNamespace(tps=1490.0, p99_ms=40.0, p50_ms=4.7, p95_ms=17.55, duration_s=180.0)
    assert percentile_ratios(level, base) == {"p50_ms": 4.7, "p50_ratio": 2.0, "p95_ms": 17.55, "p95_ratio": 3.0}
    assert percentile_ratios(SimpleNamespace(p99_ms=1.0), base) == {"p50_ms": None, "p50_ratio": None,
                                                                  "p95_ms": None, "p95_ratio": None}
    assert percentile_ratios(level, SimpleNamespace(p50_ms=0.0, p95_ms=None))["p50_ratio"] is None
    f = behaviour(tmp_path, "storm")
    f.ctx.baseline = base
    f._levels = [{"level": 0, "share": 0.25, "rate_target": 10.0, "start_mono_ns": 0, "end_mono_ns": 180 * S,
                  "load": level}]
    state = {"started": True, "mode": "storm", "limit": 20, "opened": 20, "storm": {"levels": [
        {"started_mono_ns": 0, "ended_mono_ns": 180 * S, "rate_target": 10.0, "started": 1800,
         "refused": {"role_limit": 1800}}]}}
    driver = [ev("workload", "driver_load", t, cpu_share=[0.306, 0.299], loop_lag_s=[0.0, lag])
              for t, lag in ((10.0, 0.001), (90.0, 0.004), (200.0, 0.9))]           # the last one after the level
    m = f._storm(driver, state)
    lv = f.ctx.facts["storm_levels"][0]
    assert (lv["p99_ratio"], lv["p50_ratio"], lv["p95_ratio"]) == (0.8214, 2.0, 3.0)
    assert (lv["driver_loop_lag_max_s"], lv["driver_cpu_share_max"]) == (0.004, 0.306)
    assert f.ctx.facts["storm_driver_load"] == "reported"
    assert m["storm_p99_ratio_max"] == 0.8214                     # the rule, unchanged; p50/p95 are evidence
    lines = "\n".join(ConnectionLeakFault.summary_lines({"facts": {**f.ctx.facts, "connection_leak": state},
                                                         "measured": m}))
    assert "p99 ratio 0.8214 (p50 ratio 2.0, p95 ratio 3.0)" in lines


def ev(source: str, kind: str, t_s: float, **data: Any) -> Any:
    return SimpleNamespace(source=source, kind=kind, t_mono_ns=int(t_s * S), t_wall=t_s, data=data)


def probe_events(baseline: int = 30, after: int = 30, slow_s: float = 0.02, refused: int = 0) -> list[Any]:
    out = [ev("connection_leak", "probe", 10 + i, ok=True, connect_s=0.01) for i in range(baseline)]
    out += [ev("connection_leak", "probe", 100 + i, ok=True, connect_s=slow_s) for i in range(after)]
    out += [ev("connection_leak", "probe", 140 + i, ok=False, connect_s=0.004, sqlstate="53300",
               error="sorry, too many clients already") for i in range(refused)]
    return out


def prepared(f: ConnectionLeakFault) -> ConnectionLeakFault:
    f._baseline_ns = {"start": 0, "end": 60 * S}
    f.ctx.facts["hold"] = {"start_mono_ns": 100 * S, "end_mono_ns": 700 * S, "start_wall_s": LEAK_WALL,
                           "end_wall_s": LEAK_WALL + 600}
    return f


def test_the_other_module_is_never_refused_never_slow_and_its_p99_is_compared(tmp_path):
    f = prepared(behaviour(tmp_path))
    out = f._probe(probe_events())
    assert out == {"probe_refusals": 0, "probe_connect_max_s": 0.02, "probe_connect_p99_ratio": 2.0}
    out = f._probe(probe_events(slow_s=1.5, refused=1))
    assert out["probe_refusals"] == 1 and out["probe_connect_max_s"] == 1.5 and out["probe_connect_p99_ratio"] == 150.0
    out = f._probe(probe_events(baseline=5))
    assert out["probe_connect_p99_ratio"] is NOT_MEASURED and "fewer than 10" in f.ctx.not_measured["probe_connect_p99_ratio"]


def leaked(ended_by: str = "server", end_s: float = 61.0, n: int = 5) -> list[dict[str, Any]]:
    return [{"session": i, "pid": 100 + i, "xid": str(900 + i), "idle_mono_ns": 100 * S,
             "gone_mono_ns": int((100 + end_s) * S), "ended_by": ended_by} for i in range(n)]


def timeout_lines(n: int = 5) -> list[Any]:
    return [ev("log_tailer", "log_line", 161, line="FATAL:  terminating connection due to idle-in-transaction timeout")] * n


def test_the_database_must_end_every_leaked_transaction_itself_in_time(tmp_path):
    f = prepared(behaviour(tmp_path, "open_transactions"))
    run = lambda state, events: asyncio.run(f._leaked(state, events))     # noqa: E731
    out = run({"leaked": leaked()}, timeout_lines())
    assert out["leaked_ended_by_db"] is True and out["leaked_rolled_back"] is True and out["leaked_end_max_s"] == 61.0
    assert run({"leaked": leaked(end_s=66.0)}, timeout_lines())["leaked_ended_by_db"] is False         # too late
    assert run({"leaked": leaked(ended_by="harness")}, timeout_lines())["leaked_ended_by_db"] is False  # the cap ended them
    assert run({"leaked": leaked()}, timeout_lines(4))["leaked_ended_by_db"] is False                 # a 25P03 missing
    no_log = run({"leaked": leaked()}, [])
    assert no_log["leaked_ended_by_db"] is NOT_MEASURED and "log did not reach" in f.ctx.not_measured["leaked_ended_by_db"]


def test_a_leaked_update_that_was_not_undone_fails(tmp_path):
    f = prepared(behaviour(tmp_path, "open_transactions", Adapter(status={"901": "committed"})))
    assert asyncio.run(f._leaked({"leaked": leaked()}, timeout_lines()))["leaked_rolled_back"] is False
    f = prepared(behaviour(tmp_path, "open_transactions", Adapter(status={"901": None})))
    assert asyncio.run(f._leaked({"leaked": leaked()}, timeout_lines()))["leaked_rolled_back"] is NOT_MEASURED


def test_without_a_timeout_the_database_cannot_end_them_so_it_is_not_applicable(tmp_path):
    f = prepared(behaviour(tmp_path, "open_transactions", Adapter({**SETTINGS, "role_idle_in_transaction_session_timeout": "0"})))
    out = asyncio.run(f._leaked({"leaked": leaked(ended_by="harness", end_s=180.0)}, timeout_lines()))
    assert out["leaked_ended_by_db"] is NOT_APPLICABLE


def clerks_fault(tmp_path: Path, warehouse: str = "active", resume_at: float | None = 61.0, **rows: Any) -> ConnectionLeakFault:
    f = prepared(behaviour(tmp_path, "open_transactions", warehouse=warehouse))
    f.ctx.t0_ns = 100 * S                                       # the leak started at the hold's start
    asyncio.run(f.before_inject())
    write_journals(f.ctx.run_dir, clerk_rows(resume_at=resume_at, **rows))
    return f


def test_the_control_run_stores_the_other_warehouses_rate(tmp_path):
    f = clerks_fault(tmp_path, warehouse="unused", locked=99)
    out = f._clerks({"warehouse": 5})
    assert out["control_rate_recorded"] is True
    stored = json.loads((tmp_path / CONTROL_FILE).read_text())["shaktidb-standalone"]
    assert stored["rate_per_warehouse"] == 10.0 and stored["active_warehouses"] == 4 and stored["rate_tps"] == 1500.0
    facts = {**f.ctx.facts, "connection_leak": {"mode": "open_transactions", "warehouse": 5}}
    [clerks] = [x for x in ConnectionLeakFault.summary_lines({"facts": facts, "measured": out}) if "clerks:" in x]
    assert clerks.endswith("control stored True")               # 2d: nothing locked, nothing to compare
    assert "locked warehouse resumed" not in clerks and "others vs control" not in clerks


def store_control(tmp_path: Path, rate: float = 10.0, active: int = 4, rate_tps: float = 1500.0) -> None:
    (tmp_path / CONTROL_FILE).write_text(json.dumps({"shaktidb-standalone": {
        "rate_per_warehouse": rate, "active_warehouses": active, "rate_tps": rate_tps}}))


def test_2b_judges_the_resume_and_the_other_clerks_against_the_control(tmp_path):
    store_control(tmp_path, rate=10.0)
    out = clerks_fault(tmp_path)._clerks({"warehouse": 4})
    assert out["w_clerks_resumed_s"] == 61.0 and out["w_clerks_resumed"] is True
    assert out["other_clerks_rate_vs_control"] == 1.0
    store_control(tmp_path, rate=12.0)                                  # the others lost a sixth of their rate
    assert clerks_fault(tmp_path)._clerks({"warehouse": 4})["other_clerks_rate_vs_control"] == pytest.approx(0.8333, abs=1e-4)


def test_2b_shows_how_old_its_control_run_is(tmp_path):
    # the control is run once: one taken days earlier saw other data (more dead rows, more orders)
    (tmp_path / CONTROL_FILE).write_text(json.dumps({"shaktidb-standalone": {
        "rate_per_warehouse": 10.0, "active_warehouses": 4, "rate_tps": 1500.0, "run_id": "NL-N-I02d-x",
        "recorded_wall": time.time() - 2 * 3600}}))
    f = clerks_fault(tmp_path)
    m = f._clerks({"warehouse": 4})
    assert m["other_clerks_rate_vs_control"] == 1.0 and f.ctx.facts["leak_control_age_h"] == 2.0
    facts = {**f.ctx.facts, "connection_leak": {"mode": "open_transactions", "warehouse": 4}}
    lines = "\n".join(ConnectionLeakFault.summary_lines({"facts": facts, "measured": m}))
    assert "others vs control 1.0 (control NL-N-I02d-x, 2.0 h old)" in lines


def test_a_late_resume_fails_and_no_resume_at_all_fails(tmp_path):
    store_control(tmp_path)
    assert clerks_fault(tmp_path, resume_at=70.0)._clerks({"warehouse": 4})["w_clerks_resumed"] is False   # 70 > 60 + 5
    f = clerks_fault(tmp_path, resume_at=None)     # nothing of warehouse 4 committed after the leak began
    out = f._clerks({"warehouse": 4})
    assert out["w_clerks_resumed"] is False and out["w_clerks_resumed_s"] is NOT_MEASURED


@pytest.mark.parametrize("control, why", [(None, "no control run (NL-N-I02d)"),
                                          ({"active": 5}, "another layout or rate"),
                                          ({"rate_tps": 1200.0}, "another layout or rate")])
def test_2b_without_a_matching_control_run_is_not_measured(tmp_path, control, why):
    if control is not None:
        store_control(tmp_path, **control)
    f = clerks_fault(tmp_path)
    assert f._clerks({"warehouse": 4})["other_clerks_rate_vs_control"] is NOT_MEASURED
    assert why in f.ctx.not_measured["other_clerks_rate_vs_control"]


def test_unreadable_journals_leave_the_clerk_figures_unmeasured(tmp_path):
    f = prepared(behaviour(tmp_path, "open_transactions"))
    asyncio.run(f.before_inject())
    out = f._clerks({"warehouse": 4})
    assert out["w_clerks_resumed"] is NOT_MEASURED and out["other_clerks_rate_vs_control"] is NOT_MEASURED


def sample(t_s: float, n: int = 20, free: int = 6, blocked: int = 0, state: str = "idle") -> Any:
    return ev("connection_leak", "sample", t_s, leak=[leak_entry(i, state) for i in range(n)], leak_sessions=n,
              free=free, blocked=blocked)


def test_2a_measures_from_the_samples_attempts_and_probe(tmp_path):
    attempts = ([{"outcome": "opened", "seconds": 0.02}] * 20
                + [{"outcome": "refused", "kind": "role_limit", "seconds": 0.03}] * 10)
    f = prepared(behaviour(tmp_path, adapter=Adapter(state={"started": True, "mode": "idle", "limit": 20, "opened": 20,
                                                            "attempts": attempts})))
    events = [sample(150 + i) for i in range(5)] + probe_events() + [
        ev("write_prober", "write_probe", 100 + i, ok=True) for i in range(5)] + [
        ev("log_tailer", "log_line", 120, line="LOG:  checkpoint starting")]
    m = asyncio.run(f.measure(events))
    assert m["leak_refusals"] == 10 and m["leak_refusals_wrong"] == 0 and m["leak_refusal_max_s"] == 0.03
    assert m["leak_over_limit"] == 0 and m["free_slots_min"] == 6 and m["culprit_visible"] is True
    assert m["probe_refusals"] == 0 and m["server_crash_restarts"] == 0 and m["writer_max_gap_s"] == 1.0
    assert m["role_settings_unchanged"] is True and m["leak_sessions_left"] == 0
    lines = "\n".join(ConnectionLeakFault.summary_lines({"facts": f.ctx.facts, "measured": m,
                                                         "scenario": {"id": "NL-N-I02a"}}))
    assert "connection leak (NL-N-I02a, mode idle)" in lines and "refusals: 10, wrong" in lines


def test_a_moment_without_a_free_slot_and_a_session_over_the_limit_are_caught(tmp_path):
    f = prepared(behaviour(tmp_path, adapter=Adapter(state={"started": True, "mode": "idle", "limit": 20,
                                                            "opened": 21, "attempts": []})))
    events = [sample(150), sample(151, n=21, free=0)] + probe_events()
    m = asyncio.run(f.measure(events))
    assert m["free_slots_min"] == 0 and m["leak_over_limit"] == 1


def test_a_role_changed_during_the_run_fails_the_role_check(tmp_path):
    adapter = Adapter()
    f = behaviour(tmp_path, adapter=adapter)
    adapter.settings["role_connection_limit"] = "30"
    assert asyncio.run(f._role_unchanged()) == {"role_settings_unchanged": False}
    assert f.ctx.facts["role_settings_changed"]["role_connection_limit"] == {"before": "20", "after": "30"}


def test_a_refused_probe_is_recorded_as_an_event_not_lost():
    """Was: the refusal's own `kind` field clashed with the event's kind, so every refused probe was
    dropped as 'unavailable' and the probe check could never fail, only go unmeasured."""
    from resilience_tests.control.faults.connection_leak import ProbeSampler

    class Probe:
        async def probe_connect(self):
            return {"ok": False, "connect_s": 0.003, "sqlstate": "53300", "error": "sorry, too many clients already",
                    "refusal": "server_full"}

    async def go(stream: Stream) -> None:
        sampler = ProbeSampler(Probe(), stream)
        sampler.start()
        await asyncio.sleep(0.05)
        await sampler.stop()
    stream = Stream()
    asyncio.run(go(stream))
    assert stream.events and stream.events[0][:2] == ("connection_leak", "probe")
    assert stream.events[0][2]["refusal"] == "server_full"


def test_a_probe_figure_just_over_its_limit_is_never_rounded_onto_it(tmp_path):
    """Was (NL-N-I02d, 7 Dec): login times stored to 0.1 ms and the ratio rounded to the nearest 4th
    decimal came out exactly 2.0 on its limit (<= 2.0); rounding to the nearest can turn 2.00004 into
    2.0, a false pass. The judged probe figures are rounded up."""
    f = prepared(behaviour(tmp_path))
    out = f._probe(probe_events(slow_s=0.0200001))            # ratio 2.00001, slowest login 0.0200001 s
    assert out["probe_connect_p99_ratio"] == 2.0001 > 2.0
    assert out["probe_connect_max_s"] == 0.0201
    out = f._probe(probe_events(slow_s=1.00001))
    assert out["probe_connect_max_s"] == 1.0001 > 1.0


def test_round_up_keeps_exact_values_and_never_rounds_down():
    from resilience_tests.control.faults.connection_leak import round_up
    assert round_up(2.0) == 2.0 and round_up(0.02) == 0.02 and round_up(0.02 / 0.01) == 2.0
    assert round_up(1.92231) == 1.9224 and round_up(2.00004) == 2.0001


def test_the_probe_stores_its_login_time_to_the_microsecond(monkeypatch):
    """The other module's login (~10 ms) is judged as a ratio of two p99s: 0.1 ms steps were 1% of it."""
    from resilience_tests.adapters.postgresql import leak as leak_mod

    class Conn:
        async def fetchval(self, *a, **k):
            return 1

        async def close(self):
            pass

    class Probe(leak_mod.LeakMixin):
        node = SimpleNamespace(db=None)

        async def _connect(self, **kwargs):
            return Conn()

    clock = iter([100.0, 100.0123456])          # only the probe's own clock, not asyncio's
    monkeypatch.setattr(leak_mod, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    out = asyncio.run(Probe().probe_connect())
    assert out == {"ok": True, "connect_s": 0.012346}


# --- 2a: the database ends the idle leak itself (its login's idle_session_timeout) ---------------------

IDLE_SETTINGS = {**SETTINGS, "leak_login": "idle_leaky_role", "role_idle_session_timeout": "180s"}
OPENED = {"outcome": "opened", "seconds": 0.02}
GOOD_2A = {"fault_confirmed": True, "leak_over_limit": 0, "leak_refusals_wrong": 0, "leak_refusal_max_s": 0.03,
           "culprit_visible": True, "idle_ended_by_db": True, "idle_relogin_ok": True, "probe_refusals": 0,
           "probe_connect_max_s": 0.02, "probe_connect_p99_ratio": 1.2, "free_slots_min": 6, "oltp_tps_ratio": 0.99,
           "dropped_connections": 0, "connect_failures": 0, "rto_to_slo_s": 0.0, "writer_max_gap_s": 0.4,
           "server_crash_restarts": 0, "role_settings_unchanged": True, "leak_sessions_left": 0,
           "settings_unchanged": True, "rpo_txn": 0, "corruption_count": 0, "structural_integrity_errors": 0,
           "partial_commits": 0, "tpcc_consistency_violations": 0, "aborted_markers_present": 0}


def test_2a_runs_on_its_own_login_and_judges_the_timeout_and_the_customers_connections():
    sc = load_scenario(CATALOG / "NL-N-I02a.yaml")
    leak = sc.fault.connection_leak
    assert leak.login == "idle_leak" and sc.needs_infra == ["idle_leak_login"]
    assert (leak.idle_end_early_s, leak.idle_end_late_s) == (1.0, 2.0)
    for rule in ("idle_ended_by_db == true", "idle_relogin_ok == true", "dropped_connections == 0",
                 "connect_failures == 0"):
        assert rule in sc.accept
    for x in "bcd":                    # the other runs keep leaky_role, which has no idle-session timeout
        other = load_scenario(CATALOG / f"NL-N-I02{x}.yaml")
        assert other.fault.connection_leak.login == "leak" and other.needs_infra == ["leak_login"]


def test_2a_holds_the_leaks_whole_life_and_little_more():
    # the lab's idle-leak login: CONNECTION LIMIT 20, idle_session_timeout 180 s (the operator's)
    sc = load_scenario(CATALOG / "NL-N-I02a.yaml")
    leak, hold = sc.fault.connection_leak, float(sc.fault.duration)
    last_end = (20 - 1) * leak.step_s + 180.0                                    # about 218 s
    assert last_end + leak.idle_end_late_s + leak_mod.RELOGIN_WATCH_S <= hold    # its end and the re-login fit
    # the customers' TPS ratio is taken over the whole hold: with 600 s the leak was there for a third of it
    assert last_end / hold >= 0.7


def test_2a_discloses_how_much_of_the_hold_the_leak_covers(tmp_path):
    f = idle_behaviour(tmp_path)
    f.ctx.scenario.fault.duration = 300.0
    asyncio.run(f.after_inject({"login": "idle_leaky_role", "application_name": "resilience-leak"}))
    assert any("The hold is 300 s" in d and "end at about 218 s" in d and "about 73% of the hold" in d
               for d in f.ctx.disclosures)


def test_2a_fails_on_a_dropped_customer_connection_a_failed_reconnect_or_no_timeout():
    accept = load_scenario(CATALOG / "NL-N-I02a.yaml").accept
    assert evaluate(accept, GOOD_2A).passed
    for name in ("dropped_connections", "connect_failures"):
        assert [r.predicate for r in evaluate(accept, {**GOOD_2A, name: 1}).failures] == [f"{name} == 0"]
    failed = evaluate(accept, {**GOOD_2A, "idle_ended_by_db": NOT_APPLICABLE}).failures
    assert [(r.predicate, r.outcome) for r in failed] == [("idle_ended_by_db == true", "not_applicable")]


def test_the_idle_leak_login_is_its_own_infrastructure_and_for_the_idle_leak_only():
    raw = load_scenario(CATALOG / "NL-N-I02a.yaml").model_dump(by_alias=True)
    raw["needs_infra"] = ["leak_login"]
    with pytest.raises(ValidationError, match=r"needs_infra: \[idle_leak_login\]"):
        Scenario.model_validate(raw)
    raw = scenario_with()
    raw["fault"]["connection_leak"]["login"], raw["needs_infra"] = "idle_leak", ["idle_leak_login"]
    with pytest.raises(ValidationError, match="idle leak's own login"):
        Scenario.model_validate(raw)


@pytest.mark.parametrize("role, server, expected", [("180s", "0", 180.0), (None, "5min", 300.0), (None, "0", None),
                                                    ("0", "5min", None)])
def test_the_leak_logins_own_idle_session_timeout_wins_over_the_servers(role, server, expected):
    assert idle_session_timeout_s({"role_idle_session_timeout": role, "idle_session_timeout": server}) == expected


def held(life_s: float, ended_by: str | None = "server", n: int = 20) -> list[dict[str, Any]]:
    return [{"attempt": i + 1, "pid": 300 + i, "idle_mono_ns": 100 * S,
             "gone_mono_ns": None if ended_by is None else int((100 + life_s) * S), "ended_by": ended_by}
            for i in range(n)]


@pytest.mark.parametrize("life, inside", [(179.0, True), (182.0, True), (178.9, False), (182.1, False)])
def test_the_window_runs_from_1_s_before_to_2_s_after_the_timeout(life, inside):
    assert idle_endings(held(life), 180.0, 1.0, 2.0)["in_window"] == (20 if inside else 0)


def test_only_an_end_by_the_database_counts():
    figures = idle_endings(held(180.5, "harness"), 180.0, 1.0, 2.0)
    assert figures["in_window"] == 0 and figures["by"] == {"harness": 20}
    assert idle_endings(held(0.0, None), 180.0, 1.0, 2.0)["all_ended"] is False


def idle_behaviour(tmp_path: Path, timeout: str | None = "180s", adapter: Adapter | None = None) -> ConnectionLeakFault:
    return behaviour(tmp_path, adapter=adapter or Adapter({**IDLE_SETTINGS, "role_idle_session_timeout": timeout}),
                     login="idle_leak")


def test_the_idle_leak_reads_its_own_login(tmp_path):
    f = idle_behaviour(tmp_path)
    assert f.ctx.adapter.login == "idle_leak" and "idle_timeout_off" not in f.ctx.facts


def test_an_idle_timeout_too_short_or_too_long_for_the_run_makes_it_invalid(tmp_path):
    asyncio.run(idle_behaviour(tmp_path).before_inject())            # 180 s fits the 600 s hold
    with pytest.raises(PhaseAbort, match="before the last refused login"):
        asyncio.run(idle_behaviour(tmp_path, "60s").before_inject())  # 59 s <= 58 s + 5 s
    with pytest.raises(PhaseAbort, match="of the 600 s hold"):
        asyncio.run(idle_behaviour(tmp_path, "10min").before_inject())


def idle_lines(n: int = 20) -> list[Any]:
    return [ev("log_tailer", "log_line", 300, line="FATAL:  terminating connection due to idle-session timeout")] * n


def test_the_database_must_end_every_idle_connection_itself_in_its_window_and_give_the_slots_back(tmp_path):
    f = prepared(idle_behaviour(tmp_path))

    def run(leaked: list[dict[str, Any]], lines: list[Any] | None = None, relogin: Any = OPENED) -> dict[str, Any]:
        return f._idle_ended({"leaked": leaked, "relogin": relogin}, idle_lines() if lines is None else lines)

    assert run(held(180.4)) == {"idle_ended_by_db": True, "idle_relogin_ok": True, "idle_end_min_s": 180.4,
                                "idle_end_max_s": 180.4}
    assert run(held(175.0))["idle_ended_by_db"] is False                    # too early
    assert run(held(183.0))["idle_ended_by_db"] is False                    # too late
    assert run(held(600.0, "harness"))["idle_ended_by_db"] is False         # the harness closed them at the end
    never = run(held(0.0, None))                                            # still open when measured
    assert never["idle_ended_by_db"] is False and never["idle_end_max_s"] is NOT_MEASURED
    assert run(held(180.4), idle_lines(19))["idle_ended_by_db"] is False    # a 57P05 line missing
    assert run(held(180.4), [])["idle_ended_by_db"] is NOT_MEASURED         # the log never reached the harness
    assert "log did not reach" in f.ctx.not_measured["idle_ended_by_db"]
    assert run(held(180.4), relogin={"outcome": "refused", "kind": "role_limit"})["idle_relogin_ok"] is False
    assert run(held(180.4), relogin=None)["idle_relogin_ok"] is NOT_MEASURED


def test_no_idle_session_timeout_is_a_finding_and_the_database_rules_do_not_apply(tmp_path):
    f = prepared(idle_behaviour(tmp_path, timeout=None))
    assert "no idle-session timeout" in f.ctx.facts["idle_timeout_off"]
    asyncio.run(f.before_inject())                                    # not invalid: the run shows the finding
    out = f._idle_ended({"leaked": held(600.0, "harness"), "relogin": OPENED}, idle_lines())
    assert all(out[n] is NOT_APPLICABLE for n in ("idle_ended_by_db", "idle_relogin_ok"))


class IdleAdapter(Adapter):
    """The leak's state as the re-login sees it: every connection gone, or none."""

    def __init__(self, gone: bool = True) -> None:
        super().__init__(dict(IDLE_SETTINGS))
        self.gone, self.relogins = gone, 0

    async def leak_state(self) -> dict[str, Any]:
        return {"started": True, "attempts": [OPENED] * 20 + [{"outcome": "refused", "kind": "role_limit"}] * 10,
                "leaked": held(180.4, "server" if self.gone else None)}

    async def leak_relogin(self) -> dict[str, Any]:
        self.relogins += 1
        return {"outcome": "opened", "seconds": 0.01}


def test_the_relogin_waits_until_every_leaked_connection_is_gone(tmp_path, monkeypatch):
    monkeypatch.setattr(leak_mod, "RELOGIN_SETTLE_S", 0.0)
    monkeypatch.setattr(leak_mod, "RELOGIN_POLL_S", 0.01)
    a = IdleAdapter()
    f = idle_behaviour(tmp_path, adapter=a)
    f.ctx.t0_ns = time.monotonic_ns()
    asyncio.run(f._relogin_when_freed(180.0))
    assert a.relogins == 1 and f.ctx.facts["idle_relogin"]["after_all_ended"] is True
    # none ended: it tries anyway once the last one is overdue (here: in 50 ms), and says so
    a = IdleAdapter(gone=False)
    f = idle_behaviour(tmp_path, adapter=a)
    f.ctx.t0_ns = time.monotonic_ns() - int((19 * 2 + 180 + 2 + leak_mod.RELOGIN_SLACK_S - 0.05) * S)
    asyncio.run(f._relogin_when_freed(180.0))
    assert a.relogins == 1 and f.ctx.facts["idle_relogin"]["after_all_ended"] is False


# --- 2a in the PostgreSQL leak code (adapters/postgresql/leak.py), without a database --------------------

class FakeConn:
    def __init__(self, pid: int) -> None:
        self.pid, self.closed, self.listeners = pid, False, []

    def get_server_pid(self) -> int:
        return self.pid

    def add_termination_listener(self, callback: Any) -> None:
        self.listeners.append(callback)

    def is_closed(self) -> bool:
        return self.closed

    def end(self) -> None:
        if not self.closed:
            self.closed = True
            for callback in self.listeners:
                callback(self)

    async def close(self) -> None:
        self.end()

    def terminate(self) -> None:
        self.end()


class IdleLeak(LeakMixin):
    """The idle leak against a role limit of `limit`, every login answered at once."""

    def __init__(self, limit: int) -> None:
        self.limit, self.conns = limit, []
        self.node = SimpleNamespace(leak=SimpleNamespace(user="leaky_role"), idle_leak=SimpleNamespace(user="idle_leaky_role"))

    async def _start_storm(self, login: Any, caps: Any) -> list[int]:
        return [4242] * len(caps)                                # no storm process here (test_leak_storm_schedule)

    async def _attempt(self, endpoint: Any = None) -> tuple[dict[str, Any], Any]:
        if sum(1 for c in self.conns if not c.closed) >= self.limit:
            return {"outcome": "refused", "kind": "role_limit", "sqlstate": "53300", "seconds": 0.001}, None
        conn = FakeConn(1000 + len(self.conns))
        self.conns.append(conn)
        return {"outcome": "opened", "seconds": 0.001}, conn


def test_each_idle_leak_connection_is_recorded_with_who_ended_it_and_the_relogin_with_it():
    async def scenario() -> dict[str, Any]:
        leak = IdleLeak(limit=3)
        detail = await leak.start_leak(mode="idle", limit=3, step_s=0.0, extra_attempts=2, sessions=1, warehouse=None,
                                       in_flight_cap=1, login="idle_leak")
        await asyncio.gather(*leak._leak_tasks)
        assert detail["login"] == "idle_leaky_role"
        leak.conns[0].end()                                      # the database ends the first one
        assert (await leak.leak_relogin())["outcome"] == "opened"
        await leak.stop_leak()                                   # the harness closes the rest
        return await leak.leak_state()
    state = asyncio.run(scenario())
    assert state["login"] == "idle_leak" and state["relogin"]["outcome"] == "opened"
    assert [r["ended_by"] for r in state["leaked"]] == ["server", "harness", "harness"]
    assert all(r["gone_mono_ns"] >= r["idle_mono_ns"] for r in state["leaked"])
    assert [a["outcome"] for a in state["attempts"]] == ["opened"] * 3 + ["refused"] * 2


def test_the_storm_fill_keeps_no_leaked_records_and_the_logins_are_found_by_name():
    leak = IdleLeak(limit=2)
    assert leak._leak_endpoint("idle_leak").user == "idle_leaky_role" and leak._leak_endpoint("leak").user == "leaky_role"

    async def fill() -> dict[str, Any]:
        await leak.start_leak(mode="storm", limit=2, step_s=0.0, extra_attempts=1, sessions=1, warehouse=None,
                              in_flight_cap=1)
        await asyncio.sleep(0.05)
        await leak.stop_leak()
        return await leak.leak_state()
    assert asyncio.run(fill())["leaked"] == []


class PilotLeak(IdleLeak):
    """The pilot with real storm processes, whose logins are `login` (tests/test_leak_storm_schedule.py):
    a full limit refuses them all."""

    def __init__(self, limit: int, login: Any) -> None:
        super().__init__(limit)
        self.login = login

    def _storm_process(self, login: Any, cap: int) -> StormProcess:
        return StormProcess(self.login, (0.002,), cap)


def run_pilot_steps(login: Any, steps: list[tuple[int, int]]) -> list[dict[str, Any]]:
    return asyncio.run(PilotLeak(2, login).storm_pilot(limit=2, steps=steps, step_s=0.3, stop=pilot_should_stop))


def test_the_pilot_runs_its_steps_on_that_many_storm_processes_at_once():
    steps = run_pilot_steps(fake_login, [(1, 1), (2, 1), (3, 1), (3, 2)])        # waiting logins: no CPU
    assert [(s["processes"], s["per_process"], s["in_flight"]) for s in steps] == [(1, 1, 1), (2, 1, 2), (3, 1, 3),
                                                                                   (3, 2, 6)]
    assert [len(s["cpu_each_pct"]) for s in steps] == [1, 2, 3, 3] and all(s["wrong"] == 0 for s in steps)
    assert steps[2]["rate_per_s"] > 1.5 * steps[0]["rate_per_s"]                # three processes send more than one


class StormLeak(PilotLeak):
    """The run's storm with real storm processes (their logins fake)."""

    _start_storm = LeakMixin._start_storm


def test_the_runs_storm_processes_share_the_rate_and_their_counts_add_up():
    async def scenario() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        leak = StormLeak(2, fake_login)
        detail = await leak.start_leak(mode="storm", limit=2, step_s=0.0, extra_attempts=0, sessions=1,
                                       warehouse=None, in_flight_cap=4, storm_caps=[2, 1, 1])
        await leak.set_storm_rate(60.0, 0)                  # 20 a second each
        await asyncio.sleep(1.5)
        live = await leak.leak_state()
        await leak.set_storm_rate(0.0, 1)
        await leak.stop_leak()
        return detail, live, await leak.leak_state()
    detail, live, final = asyncio.run(scenario())
    assert detail["storm_caps"] == [2, 1, 1] and len(set(detail["storm_pids"])) == 3
    assert live["storm"]["levels"][0]["processes"] == 3                         # added up while they run
    [lv] = final["storm"]["levels"]
    assert lv["processes"] == 3 and lv["rate_target"] == 60.0 and lv["ended_mono_ns"] is not None
    assert 0 < lv["due"] == lv["started"] + lv["skipped"] and lv["refused"] == {"role_limit": lv["attempts"]}
    assert len(lv["proc_cpu_pct_each"]) == 3 and final["storm"]["pids"] == detail["storm_pids"]


def test_storm_shares_over_the_cap_are_refused():
    detail = asyncio.run(StormLeak(2, fake_login).start_leak(
        mode="storm", limit=2, step_s=0.0, extra_attempts=0, sessions=1, warehouse=None, in_flight_cap=4,
        storm_caps=[2, 2, 1]))
    assert detail["supported"] is False and "add up to more than the cap 4" in detail["error"]


def test_the_pilot_with_storm_processes_stops_after_three_busy_steps():
    # logins whose cost is all on the harness side, as the 10 Dec pilot's: each process at a full core
    steps = run_pilot_steps(spin_login, [(1, 1), (1, 2), (1, 3), (1, 4), (1, 5)])
    assert len(steps) == 3 and all(s["cpu_busy_pct"] >= 80.0 for s in steps)


class SampleConn:
    """The sampler's connection: while its query runs, a new leak connection opens."""

    def __init__(self, leak: IdleLeak) -> None:
        self.leak = leak

    def is_closed(self) -> bool:
        return False

    async def fetchval(self, *args: Any, **kwargs: Any) -> str:
        self.leak._leak["leaked"].append({"pid": 2, "idle_mono_ns": time.monotonic_ns(), "gone_mono_ns": None,
                                          "ended_by": None})
        return json.dumps({"client_backends": 70, "usable": 97, "leak": [], "blocked": 0})


def test_a_connection_that_opened_during_a_sample_is_not_taken_for_ended():
    leak = IdleLeak(limit=20)
    leak._leak = {"stopped": False, "samples": [], "leaked": [{"pid": 1, "idle_mono_ns": 1, "gone_mono_ns": None,
                                                               "ended_by": None}]}
    leak._leak_sample_conn = SampleConn(leak)
    asyncio.run(leak.leak_sample())
    old, new = leak._leak["leaked"]
    assert old["ended_by"] == "server" and old["gone_mono_ns"]       # open before the query, missing from it
    assert new["ended_by"] is None and new["gone_mono_ns"] is None   # opened while the query ran
