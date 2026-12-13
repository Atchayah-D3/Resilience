"""NL-N-I02 through the real orchestrator: all nine phases, the real connection-leak driver and
behaviour, the real workload and probes, against a fake engine whose leak, slots and probe are
scripted.

Shortened (no warm-up, a short baseline and hold, samples and probes every 0.2 s). The scenarios are
catalogued on the TPC-C workload; the fake engine has none, so here they run on the marker workload
with the catalog's own rules -- less those only TPC-C produces (its gates; 2b's per-warehouse journal
figures are covered in tests/test_connection_leak.py).
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import pytest

from resilience_tests.adapters.base import Capability, register_adapter
from resilience_tests.control import killswitch
from resilience_tests.control import orchestrator as orch
from resilience_tests.control.faults import connection_leak as behaviour_mod
from resilience_tests.control.killswitch import ledger_for
from resilience_tests.control.matrix import RunPlanItem
from resilience_tests.control.orchestrator import RunOptions, TestOrchestrator
from resilience_tests.control.profile import DbEndpoint
from resilience_tests.execution.injectors import connection_leak as driver_mod
from resilience_tests.execution.injectors.connection_leak import OsSshConnectionLeakDriver
from tests.test_connection_leak import SETTINGS
from tests.test_lock_pileup_run import ActiveService, QuietTail
from tests.test_orchestrator import OutageAdapter, outcomes, scenario, why
from tests.test_orchestrator import env  # noqa: F401  (env is a fixture)

HOLD_S = 6.0
BASELINE_S = 6
TPCC_ONLY = {"partial_commits == 0", "tpcc_consistency_violations == 0", "aborted_markers_present == 0"}


class Leak:
    """The fake engine's leak, slots and probe, shared by every adapter instance."""

    settings: dict[str, Any] = {}
    in_use = 70
    running = False
    mode = ""
    started_ns = 0
    attempts: list[dict[str, Any]] = []
    levels: list[dict[str, Any]] = []
    sessions = 20
    refusal = ("role_limit", 0.02)
    probe_ok = True
    reach = 1.0                       # share of each storm level's scheduled attempts that started
    storm_cpu: float | None = 40.0    # the storm process's own CPU in each level, % of a core
    calls: list[str] = []
    caps: list[int] = []              # 2c: the storm processes' shares of the attempts in flight
    login = ""
    idle_life_s = 2.1                 # 2a: how long after its login the database ends each idle connection
    ended_by = "server"
    relogin = "opened"
    timeout_lines = 20                # 2a: the engine's log lines for those ends


def reset_leak() -> None:
    Leak.settings, Leak.in_use, Leak.running, Leak.mode, Leak.started_ns = dict(SETTINGS), 70, False, "", 0
    Leak.settings["role_idle_session_timeout"] = "2s"        # read only for the idle leak's login (2a)
    Leak.login, Leak.idle_life_s, Leak.ended_by, Leak.relogin, Leak.timeout_lines = "", 2.1, "server", "opened", 20
    Leak.attempts, Leak.levels, Leak.sessions, Leak.calls, Leak.reach, Leak.caps = [], [], 20, [], 1.0, []
    Leak.refusal, Leak.probe_ok, Leak.storm_cpu = ("role_limit", 0.02), True, 40.0


@register_adapter
class LeakEngine(OutageAdapter):
    engine = "orch-leak-fake"
    capabilities = OutageAdapter.capabilities | {Capability.CONNECTION_LEAK}

    def tpcc_layout(self) -> dict[str, Any] | None:
        return {"warehouses": 10, "active_warehouses": 4, "extra_warehouses": (5, 10)}

    def crash_restart_log_patterns(self) -> tuple[str, ...]:
        return (r"server process \(PID \d+\) was terminated by signal", r"all server processes terminated")

    def idle_session_timeout_log_patterns(self) -> tuple[str, ...]:
        return (r"terminating connection due to idle-session timeout",)

    async def observe_leak_settings(self, login: str = "leak") -> dict[str, Any]:
        settings = dict(Leak.settings)
        if login != "idle_leak":
            settings["role_idle_session_timeout"] = None
        return settings

    async def leak_slots(self) -> dict[str, int]:
        return {"usable": 97, "client_backends": Leak.in_use}

    async def start_leak(self, *, mode, limit, step_s, extra_attempts, sessions, warehouse, in_flight_cap,
                         login="leak", storm_caps=None):
        Leak.calls.append("start")
        Leak.caps = list(storm_caps or [in_flight_cap])
        Leak.login = login
        Leak.running, Leak.mode, Leak.started_ns = True, mode, time.monotonic_ns()
        kind, seconds = Leak.refusal
        Leak.attempts = [{"outcome": "opened", "seconds": 0.01}] * limit
        if mode == "idle":
            Leak.attempts += [{"outcome": "refused", "sqlstate": "53300", "kind": kind, "seconds": seconds}] * extra_attempts
        return {"supported": True, "t0_mono_ns": Leak.started_ns, "mode": mode, "login": "leaky_role", "limit": limit,
                "application_name": "resilience-leak", "in_flight_cap": in_flight_cap, "storm_caps": Leak.caps,
                "storm_pids": [9000 + i for i in range(len(Leak.caps))]}

    async def set_storm_rate(self, rate_per_s: float, level: int) -> None:
        now = time.monotonic_ns()
        if Leak.levels and Leak.levels[-1]["ended_mono_ns"] is None:
            last = Leak.levels[-1]
            last["ended_mono_ns"] = now
            due = int(last["rate_target"] * (now - last["started_mono_ns"]) / 1e9)
            started = int(due * Leak.reach)
            kind, seconds = Leak.refusal
            last.update(due=due, started=started, skipped=due - started, attempts=started, refused={kind: started},
                        max_s=seconds, proc_cpu_pct_mean=Leak.storm_cpu, proc_cpu_pct_max=Leak.storm_cpu,
                        loop_lag_max_s=0.002, processes=len(Leak.caps),
                        proc_cpu_pct_each=[Leak.storm_cpu] * len(Leak.caps))
        if rate_per_s > 0:
            Leak.levels.append({"level": level, "rate_target": rate_per_s, "started_mono_ns": now, "ended_mono_ns": None,
                                "due": 0, "skipped": 0, "attempts": 0, "refused": {}, "opened": 0, "errors": 0,
                                "max_s": 0.0})

    async def leak_sample(self) -> dict[str, Any]:
        n = Leak.sessions if Leak.running else 0
        entries = [{"pid": 100 + i, "role": "leaky_role", "state": "idle", "xid": False, "rows": False} for i in range(n)]
        return {"client_backends": Leak.in_use + n, "usable": 97, "free": 97 - Leak.in_use - n, "leak": entries,
                "leak_sessions": n, "blocked": 0, "waiting": 0, "t_mono_ns": time.monotonic_ns()}

    async def leak_state(self) -> dict[str, Any]:
        if not Leak.started_ns:
            return {"started": False}
        return {"started": True, "mode": Leak.mode, "limit": 20, "opened": 20, "attempts": list(Leak.attempts),
                "stopped": not Leak.running, "started_mono_ns": Leak.started_ns, "leaked": self._leaked(),
                "warehouse": None, "samples": [], "storm": {"cap": 4, "levels": [dict(lv) for lv in Leak.levels]},
                "login": Leak.login, "relogin": next(({"outcome": Leak.relogin} for c in Leak.calls if c == "relogin"),
                                                     None)}

    @staticmethod
    def _leaked() -> list[dict[str, Any]]:
        """2a: the idle connections, each gone once its life has passed (or the leak was stopped)."""
        if Leak.mode != "idle":
            return []
        gone_at = Leak.started_ns + int(Leak.idle_life_s * 1e9)
        gone = time.monotonic_ns() >= gone_at or not Leak.running
        return [{"attempt": i + 1, "pid": 100 + i, "idle_mono_ns": Leak.started_ns,
                 "gone_mono_ns": gone_at if gone else None, "ended_by": Leak.ended_by if gone else None}
                for i in range(20)]

    async def leak_relogin(self) -> dict[str, Any]:
        Leak.calls.append("relogin")
        return {"outcome": Leak.relogin, "seconds": 0.01}

    async def stop_leak(self) -> dict[str, Any]:
        Leak.running = False
        return {"stopped": True}

    async def revert_leak(self) -> dict[str, Any]:
        Leak.calls.append("revert")
        Leak.running = False
        return {"sessions_remaining": 0}

    async def leak_leftovers(self) -> dict[str, Any]:
        return {"sessions": 0}

    async def probe_connect(self) -> dict[str, Any]:
        if Leak.probe_ok or not Leak.running:
            return {"ok": True, "connect_s": 0.01}
        return {"ok": False, "connect_s": 0.003, "sqlstate": "53300", "error": "sorry, too many clients already",
                "refusal": "server_full"}


class IdleTimeoutTail(QuietTail):
    """The engine's log: nothing about a crash, and in 2a one idle-session timeout line per connection
    the database ended, written when it ended them."""

    def start(self) -> None:
        super().start()
        self._task = asyncio.create_task(self._idle_ends())

    async def _idle_ends(self) -> None:
        while not (Leak.mode == "idle" and Leak.started_ns and Leak.ended_by == "server"
                   and time.monotonic_ns() >= Leak.started_ns + int(Leak.idle_life_s * 1e9)):
            await asyncio.sleep(0.05)
        for _ in range(Leak.timeout_lines):
            self.stream.emit("log_tailer", "log_line", line="FATAL:  terminating connection due to idle-session timeout")

    async def stop(self) -> None:
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        await super().stop()


@pytest.fixture
def leak_env(env, monkeypatch):
    reset_leak()
    login = lambda user: DbEndpoint(host="127.0.0.1", port=5432, dbname="x", user=user)   # noqa: E731
    node = env.nodes[0].model_copy(update={"leak": login("leaky_role"), "idle_leak": login("idle_leaky_role")})
    profile = env.model_copy(update={"database": env.database.model_copy(update={"engine": "orch-leak-fake"}),
                                     "infra": ["leak_login", "idle_leak_login"], "nodes": [node]})
    monkeypatch.setattr(driver_mod, "RemoteHost", ActiveService)
    monkeypatch.setattr(orch, "LogTailer", IdleTimeoutTail)
    for name, value in (("IDLE_REFUSAL_MARGIN_S", 0.1), ("RELOGIN_WATCH_S", 0.5), ("RELOGIN_SLACK_S", 1.0),
                        ("RELOGIN_SETTLE_S", 0.05), ("RELOGIN_POLL_S", 0.05)):
        monkeypatch.setattr(behaviour_mod, name, value)
    monkeypatch.setattr(behaviour_mod.LeakSampler, "interval_s", 0.2)
    monkeypatch.setattr(behaviour_mod.ProbeSampler, "interval_s", 0.2)
    monkeypatch.setattr(behaviour_mod, "PROBE_BASELINE_MIN", 5)
    for mod in (driver_mod, behaviour_mod):              # a 4-CPU harness host, as e2-u22-3's: 2 storm processes
        monkeypatch.setattr(mod, "harness_cpus", lambda: 4)
    monkeypatch.setattr(orch, "resolve", lambda fault, prof: OsSshConnectionLeakDriver(prof, fault.type))
    monkeypatch.setattr(killswitch, "resolve_by_name",
                        lambda section, driver, prof, fault_type="": OsSshConnectionLeakDriver(prof, fault_type))
    return profile


def short(sid: str, **plan: Any) -> Any:
    """Shortened; 2a also on a 2 s idle-session timeout, ended between 0.2 s before and 0.5 s after it."""
    if sid == "NL-N-I02a":
        plan = {"step_s": 0.05, "idle_end_early_s": 0.2, "idle_end_late_s": 0.5, **plan}
    sc = scenario(sid)
    marker = scenario("NL-C-01").workload.model_copy(update={"latency_from": "intended_start"})
    leak = sc.fault.connection_leak.model_copy(update=plan)
    duration = leak.storm_duration_s() if leak.mode == "storm" else HOLD_S
    return sc.model_copy(update={
        "workload": marker, "accept": [a for a in sc.accept if a not in TPCC_ONLY],
        "requires": [r for r in sc.requires if r != "tpcc_workload"],
        "fault": sc.fault.model_copy(update={"duration": duration, "connection_leak": leak}),
        "steady_state": sc.steady_state.model_copy(update={"duration_s": BASELINE_S, "warmup_s": 0.0})})


def run(profile, sc) -> dict[str, Any]:
    item = RunPlanItem(scenario=sc, env_class=profile.env_class, role="standalone", node=profile.nodes[0])
    return asyncio.run(TestOrchestrator(item, profile, RunOptions()).run())


def test_2a_the_limit_contains_the_leak_and_the_other_module_still_connects(leak_env):
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "passed", why(results)
    m = results["measured"]
    assert m["fault_confirmed"] is True and m["leak_refusals"] == 10 and m["leak_refusals_wrong"] == 0
    assert m["leak_over_limit"] == 0 and m["free_slots_min"] == 7 and m["probe_refusals"] == 0
    assert m["culprit_visible"] is True and m["leak_sessions_left"] == 0
    assert m["idle_ended_by_db"] is True and m["idle_relogin_ok"] is True and m["idle_end_max_s"] == 2.1
    assert m["dropped_connections"] == 0 and m["connect_failures"] == 0
    assert Leak.login == "idle_leak" and Leak.calls[0] == "start" and "revert" in Leak.calls
    assert Leak.calls.index("relogin") < Leak.calls.index("revert")          # during the hold
    assert not [e for e in ledger_for(leak_env).outstanding() if e.run_id == results["run_id"]]
    with open(f"{results['evidence_dir']}/summary.txt") as summary:
        assert "connection leak (NL-N-I02a, mode idle)" in summary.read()


def test_idle_connections_the_database_ended_too_early_fail_the_run(leak_env):
    Leak.idle_life_s = 1.0                                   # 2 s timeout: ended a second early
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "failed", why(results)
    assert outcomes(results)["idle_ended_by_db == true"] == "fail"


def test_slots_that_did_not_come_back_fail_the_run(leak_env):
    Leak.relogin = "refused"
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "failed", why(results)
    assert outcomes(results)["idle_relogin_ok == true"] == "fail"


def test_a_refusal_by_a_full_server_instead_of_the_role_fails_the_run(leak_env):
    Leak.refusal = ("server_full", 0.02)
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "failed", why(results)
    assert outcomes(results)["leak_refusals_wrong == 0"] == "fail"


def test_a_slow_refusal_fails_the_run(leak_env):
    Leak.refusal = ("role_limit", 1.6)
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "failed", why(results)
    assert outcomes(results)["leak_refusal_max_s <= 1.0"] == "fail"


def test_the_other_module_refused_fails_the_run(leak_env):
    Leak.probe_ok = False
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "failed", why(results)
    assert outcomes(results)["probe_refusals == 0"] == "fail", why(results)


def test_a_leak_above_its_limit_fails_the_run(leak_env):
    Leak.sessions = 21
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "failed", why(results)
    assert outcomes(results)["leak_over_limit == 0"] == "fail"


def test_too_few_free_slots_make_the_run_invalid_before_anything_is_applied(leak_env):
    Leak.in_use = 74                                    # 97 - 74 - 20 - 1 = 2 free
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "aborted", why(results)
    assert "leaves 2 free, fewer than 5" in str(results["error"]) and "start" not in Leak.calls


def test_a_superuser_leak_login_makes_the_run_invalid_at_init(leak_env):
    Leak.settings["role_superuser"] = "true"
    results = run(leak_env, short("NL-N-I02a"))
    assert results["status"] == "aborted", why(results)
    phases = {p["phase"]: p["outcome"] for p in results["phases"]}
    assert phases["init"] == "aborted" and "baseline" not in phases


def storm(leak_env) -> dict[str, Any]:
    (leak_env.driver_host.run_dir and open(f"{leak_env.driver_host.run_dir}/{behaviour_mod.PILOT_FILE}", "w")).write(
        json.dumps({leak_env.nodes[0].name: {"max_rate_per_s": 40.0, "in_flight": 2, "cpu_busy_pct": 50,
                                             "cpu_measure": "process", **behaviour_mod.pilot_identity(Leak.settings, {}),
                                             "steps": [
            {"processes": 1, "per_process": 1, "in_flight": 1, "rate_per_s": 15.0, "cpu_busy_pct": 40,
             "cpu_each_pct": [40.0], "wrong": 0},
            {"processes": 2, "per_process": 1, "in_flight": 2, "rate_per_s": 40.0, "cpu_busy_pct": 50,
             "cpu_each_pct": [50.0, 50.0], "wrong": 0}]}}))
    return run(leak_env, short("NL-N-I02c", storm_fill_s=1.0, storm_level_s=2.0))


def test_2c_every_level_runs_with_its_own_window_and_the_run_passes(leak_env):
    results = storm(leak_env)
    assert results["status"] == "passed", why(results)
    m = results["measured"]
    assert m["fault_confirmed"] is True and isinstance(m["storm_tps_ratio_min"], float)
    levels = results["facts"]["storm_levels"]
    assert [lv["rate_target"] for lv in levels] == [10.0, 20.0, 40.0]
    assert Leak.caps == [2, 2] and results["facts"]["storm_max"]["processes"] == 2       # 4 CPUs, 4 in flight
    assert results["facts"]["storm_login_cost"]["ratio"] >= 0.75                        # the pilot still holds
    assert not [e for e in ledger_for(leak_env).outstanding() if e.run_id == results["run_id"]]


def test_2c_whose_storm_fell_short_is_invalid_with_its_measures_kept(leak_env):
    Leak.reach = 0.87                 # as on 8 Dec 2026: the top level's attempts fell short of 90%
    results = storm(leak_env)
    assert results["status"] == "aborted", why(results)
    assert "invalid run: the storm was not delivered as planned" in str(results["error"])
    assert results["verdict"] is None
    m = results["measured"]
    assert m["fault_confirmed"] is False and m["leak_refusals_wrong"] == 0 and m["rpo_txn"] == 0
    assert not [e for e in ledger_for(leak_env).outstanding() if e.run_id == results["run_id"]]


def test_2c_whose_storm_process_was_busy_is_invalid_with_its_measures_kept(leak_env):
    Leak.storm_cpu = 90.0             # as the main loop was at level 3 on 9 Dec 2026, now the storm's own process
    results = storm(leak_env)
    assert results["status"] == "aborted", why(results)
    assert "invalid run: a storm process was busy or not measured" in str(results["error"])
    assert results["verdict"] is None and results["measured"]["fault_confirmed"] is True
    assert [lv["storm_proc_cpu_pct_mean"] for lv in results["facts"]["storm_levels"]] == [90.0] * 3


def test_2c_without_a_pilot_is_invalid(leak_env):
    results = run(leak_env, short("NL-N-I02c", storm_fill_s=1.0, storm_level_s=2.0))
    assert results["status"] == "aborted", why(results)
    assert "no storm pilot" in str(results["error"]) and "start" not in Leak.calls
