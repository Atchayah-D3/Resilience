"""NL-N-E01a and E01d through the real orchestrator: all nine phases, the real resource-limit driver,
behaviour and samplers, against a fake target whose systemd unit and cgroup files are scripted (spec 015).

Shortened: a 6 s baseline, a 4 s hold, samples every 0.2 s, SLO sustain 2 s (the env fixture). The scenario
is catalogued on the TPC-C workload; the fake engine has none, so it runs on the marker workload with the
catalog's own rules, less those only TPC-C produces (its gates, covered elsewhere)."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from resilience_tests.adapters.base import IntegrityResult, register_adapter
from resilience_tests.adapters.postgresql.bulk_load import checkpoint_log_entry
from resilience_tests.control import killswitch
from resilience_tests.control import orchestrator as orch
from resilience_tests.control.faults import resource_limit as behaviour_mod
from resilience_tests.control.killswitch import ledger_for
from resilience_tests.control.matrix import RunPlanItem
from resilience_tests.control.orchestrator import RunOptions, TestOrchestrator
from resilience_tests.execution import cgroup
from resilience_tests.execution.injectors import resource_limit as driver_mod
from resilience_tests.execution.injectors.resource_limit import OsSshResourceLimitDriver
from resilience_tests.execution.probes import resource_limit as probes_mod
from resilience_tests.execution.remote import RemoteResult
from tests.test_orchestrator import OutageAdapter, outcomes, scenario, why
from tests.test_orchestrator import env  # noqa: F401  (env is a fixture)

BASELINE_S = 6
HOLD_S = 4.0
TPCC_ONLY = {"partial_commits == 0", "tpcc_consistency_violations == 0", "aborted_markers_present == 0"}
LINE = "2026-12-31 11:25:14.133 IST [1] LOG:  "


class Unit:
    """The target's database unit: its cgroup counters grow with time; a CPU limit makes it throttle."""

    @classmethod
    def reset(cls) -> None:
        cls.t_ref = time.monotonic()
        cls.cores = 1.3
        cls.cpu_max, cls.io_max, cls.cpu_prop, cls.iops_prop = "max 100000\n", "", "infinity", ""
        cls.limited_since: float | None = None
        cls.throttled_before = 0
        cls.pid_cgroup = "/system.slice/x.service"
        cls.clear_ignored = False
        cls.wios_rate = 590.0
        cls.walsync_in_limit = 3
        cls.calls: list[str] = []

    @classmethod
    def now(cls) -> float:
        return time.monotonic() - cls.t_ref

    @classmethod
    def throttled(cls) -> int:
        extra = int((time.monotonic() - cls.limited_since) * 10) if cls.limited_since and "max" not in cls.cpu_max else 0
        return cls.throttled_before + extra

    @classmethod
    def cpu_stat(cls) -> str:
        t = cls.now()
        return (f"usage_usec {int(t * cls.cores * 1e6)}\nuser_usec 1\nsystem_usec 1\nnr_periods {int(t * 10)}\n"
                f"nr_throttled {cls.throttled()}\nthrottled_usec {cls.throttled() * 50_000}\n")

    @classmethod
    def io_stat(cls) -> str:
        wios = int(cls.now() * cls.wios_rate) if cls.io_max else int(cls.now() * 2000)
        return f"253:0 rbytes=0 wbytes={wios * 8192} rios=0 wios={wios} dbytes=0 dios=0\n"

    @classmethod
    def answer(cls, command: str) -> RemoteResult:
        cls.calls.append(command)
        if " is-active " in command:
            return RemoteResult(0, "active", "")
        if "show -p ControlGroup" in command:
            return RemoteResult(0, "/system.slice/x.service\n", "")
        if "show -p CPUQuotaPerSecUSec" in command:
            return RemoteResult(0, f"CPUQuotaPerSecUSec={cls.cpu_prop}\nIOWriteIOPSMax={cls.iops_prop}\n", "")
        if "postmaster.pid" in command:
            return RemoteResult(0, "4242", "")
        if command.startswith("cat /proc/"):
            return RemoteResult(0, f"0::{cls.pid_cgroup}\n", "")
        if cgroup.SAMPLE_MARK in command:
            return RemoteResult(0, cls.cpu_stat() + cgroup.SAMPLE_MARK + "\n" + cls.io_stat() + cgroup.SAMPLE_MARK
                                + "\ncpu  1 2 3 4 5 6 7 8 0 0\n", "")
        if "cpu.max" in command:
            return RemoteResult(0, cls.cpu_max, "")
        if "io.max" in command:
            return RemoteResult(0, cls.io_max, "")
        if "cpu.stat" in command:
            return RemoteResult(0, cls.cpu_stat(), "")
        if command.startswith("ls -1 "):
            return RemoteResult(2, "", "")
        if "set-property" in command:
            if "CPUQuota= IOWriteIOPSMax=" in command:
                if not cls.clear_ignored:
                    cls.throttled_before = cls.throttled()
                    cls.cpu_max, cls.io_max, cls.cpu_prop, cls.iops_prop = "max 100000\n", "", "infinity", ""
                    cls.limited_since = None
                return RemoteResult(0, "", "")
            if "CPUQuota=" in command:
                pct = int(command.split("CPUQuota=")[1].split("%")[0])
                cls.cpu_max, cls.cpu_prop, cls.limited_since = f"{pct * 1000} 100000\n", f"{pct * 10}ms", time.monotonic()
            else:
                cls.io_max, cls.iops_prop = "253:0 rbps=max wbps=max riops=max wiops=600\n", "/data 600"
            return RemoteResult(0, "", "")
        return RemoteResult(0, "", "")


class Host:
    def __init__(self, *a: Any, **k: Any) -> None:
        pass

    async def __aenter__(self) -> Host:
        return self

    async def __aexit__(self, *a: Any) -> None:
        return None

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def run(self, command: str, *, timeout_s: float, check: bool = True) -> RemoteResult:
        return Unit.answer(command)


class UnitEngine(OutageAdapter):
    engine = "orch-limit-fake"

    def crash_restart_log_patterns(self) -> tuple[str, ...]:
        return (r"server process \(PID \d+\) was terminated by signal",)

    def checkpoint_log_entry(self, line: str) -> dict[str, Any] | None:
        return checkpoint_log_entry(line)

    async def observe_load_settings(self) -> dict[str, Any]:
        return {"max_wal_size": "8GB", "max_wal_size_bytes": str(8 * 1024 ** 3), "checkpoint_timeout": "5min",
                "checkpoint_timeout_s": "300", "log_checkpoints": "on", "server_version": "17.11.1.0"}

    async def wal_directory_bytes(self) -> int:
        return 6 * 1024 ** 3

    async def probe_connect(self) -> dict[str, Any]:
        return {"ok": True, "connect_s": 0.01}

    async def activity_snapshot(self) -> dict[str, Any]:
        waits = {"IO:WALSync": Unit.walsync_in_limit} if Unit.io_max else {}
        return {"wait_events": waits, "dead_tuples": 0, "longest_transaction_s": 0.0}

    async def integrity_check(self, timeout_s: float) -> IntegrityResult:
        return IntegrityResult(structural_errors=0, checksum_failures=0,
                               detail={"databases": [self.node.db.dbname], "excluded_relations": []})


class CheckpointTail:
    """The engine's log: a timed checkpoint every second, completed 0.2 s later."""

    def __init__(self, node: Any, stream: Any) -> None:
        self.stream = stream
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        while True:
            self.stream.emit("log_tailer", "log_line", line=LINE + "checkpoint starting: time")
            await asyncio.sleep(0.2)
            self.stream.emit("log_tailer", "log_line", line=LINE + "checkpoint complete: wrote 9 buffers (0.1%); 0 WAL "
                             "file(s) added, 0 removed, 0 recycled; write=0.150 s, sync=0.001 s, total=0.200 s; sync files=3")
            await asyncio.sleep(0.8)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


@pytest.fixture
def limit_env(env, monkeypatch):  # noqa: F811
    Unit.reset()
    register_adapter(UnitEngine)
    node = env.nodes[0].model_copy(update={"service": "x.service"})
    profile = env.model_copy(update={"database": env.database.model_copy(update={"engine": "orch-limit-fake"}),
                                     "infra": ["service_limits"], "nodes": [node]})
    for mod in (driver_mod, probes_mod):
        monkeypatch.setattr(mod, "RemoteHost", Host)
    monkeypatch.setattr(driver_mod, "QUIET_CHECK_S", 0.2)
    monkeypatch.setattr(probes_mod, "SAMPLE_INTERVAL_S", 0.2)
    monkeypatch.setattr(probes_mod.CgroupSampler, "interval_s", 0.2)
    monkeypatch.setattr(probes_mod.HealthProbe, "interval_s", 0.2)
    monkeypatch.setattr(behaviour_mod, "CHECKPOINT_WAIT_EXTRA_S", 1.0)
    monkeypatch.setattr(behaviour_mod, "CHECKPOINT_POLL_S", 0.2)
    monkeypatch.setattr(orch, "LogTailer", CheckpointTail)
    monkeypatch.setattr(orch, "resolve", lambda fault, prof: OsSshResourceLimitDriver(prof, fault.type))
    monkeypatch.setattr(killswitch, "resolve_by_name",
                        lambda section, driver, prof, fault_type="": OsSshResourceLimitDriver(prof, fault_type))
    return profile


def short(sid: str = "NL-N-E01a", **block: Any) -> Any:
    sc = scenario(sid)
    marker = scenario("NL-C-01").workload.model_copy(update={"latency_from": "intended_start"})
    limit = sc.fault.resource_limit.model_copy(update=block)
    return sc.model_copy(update={
        "workload": marker, "accept": [a for a in sc.accept if a not in TPCC_ONLY],
        "requires": [r for r in sc.requires if r != "tpcc_workload"],
        "fault": sc.fault.model_copy(update={"duration": HOLD_S, "resource_limit": limit}),
        "steady_state": sc.steady_state.model_copy(update={"duration_s": BASELINE_S, "warmup_s": 0.0})})


def run(profile: Any, sc: Any) -> dict[str, Any]:
    item = RunPlanItem(scenario=sc, env_class=profile.env_class, role="standalone", node=profile.nodes[0])
    return asyncio.run(TestOrchestrator(item, profile, RunOptions()).run())


def failed(results: dict[str, Any]) -> set[str]:
    return {p for p, o in outcomes(results).items() if o != "pass"}


def test_a_cpu_limit_that_throttles_and_is_removed_passes(limit_env):
    results = run(limit_env, short())
    assert results["status"] == "passed", why(results)
    m, facts = results["measured"], results["facts"]
    assert m["fault_confirmed"] is True and m["limit_restored"] is True and m["proportion_ok"] is True
    assert facts["limit_level"]["limit_pct"] == 50 and facts["resource_limit"]["cpu_max_applied"].strip() == "50000 100000"
    assert m["baseline_cores_used"] == pytest.approx(1.3, rel=0.05) and m["throttled_share"] > 0
    assert Unit.cpu_max.strip() == "max 100000"                           # nothing left on the unit
    assert not [e for e in ledger_for(limit_env).outstanding() if e.run_id == results["run_id"]]
    summary = (Path(limit_env.driver_host.run_dir) / results["run_id"] / "summary.txt").read_text()
    assert "service limit (NL-N-E01a)" in summary and "CPUQuota=50%" in summary


def test_a_derived_level_is_applied_from_the_baseline(limit_env):
    results = run(limit_env, short("NL-N-E01b"))
    assert results["status"] == "passed", why(results)
    assert results["facts"]["limit_level"]["limit_pct"] in (103, 104)     # 0.8 x ~1.3 cores
    assert any("CPUQuota=10" in c for c in Unit.calls if "set-property" in c)


def test_a_limit_already_in_force_is_invalid_at_init_and_nothing_is_applied(limit_env):
    Unit.cpu_max = "50000 100000\n"
    results = run(limit_env, short())
    assert results["status"] == "aborted" and "already in force" in why(results)
    assert not any("set-property" in c for c in Unit.calls)


def test_a_unit_that_does_not_hold_our_postmaster_is_invalid(limit_env):
    Unit.pid_cgroup = "/system.slice/another.service"
    results = run(limit_env, short())
    assert results["status"] == "aborted" and "not in the unit's cgroup" in why(results)
    assert not any("set-property" in c for c in Unit.calls)


def test_a_limit_that_cannot_be_removed_leaves_the_run_in_error(limit_env):
    Unit.clear_ignored = True
    results = run(limit_env, short())
    assert results["status"] in ("error", "failed"), why(results)
    assert results["measured"].get("limit_restored") is not True


def test_a_disk_limit_at_its_rate_with_rising_waits_passes(limit_env):
    results = run(limit_env, short("NL-N-E01d"))
    assert results["status"] == "passed", why(results)
    m = results["measured"]
    assert m["fault_confirmed"] is True and m["disk_device"] == "253:0" and m["disk_writes_per_s_mean"] > 540


def test_a_disk_limit_the_database_never_reaches_is_not_confirmed(limit_env):
    Unit.wios_rate = 300.0
    results = run(limit_env, short("NL-N-E01d"))
    assert "fault_confirmed == true" in failed(results), why(results)
