"""NL-N-I06c, backup at peak limited to a quarter of the CPU cores (specs/015-nl-n-i06c-physical-backup-cpu-limit):
NL-N-I06a's physical backup with its processes pinned (taskset) to cpu_share of the target's cores, read
from the target; the limit is proved on the running backup processes. Each new line fails for its own
reason, and none passes by absence of data."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

import resilience_tests.control.faults  # noqa: F401  (registers behaviours)
import resilience_tests.execution.injectors  # noqa: F401  (registers drivers)
from catalog.schema import CATALOG_ROOT, Scenario, load_catalog
from resilience_tests.adapters.postgresql.adapter import PostgreSQLAdapter
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults import physical_backup as fpb
from resilience_tests.execution.injectors import physical_backup as drv
from resilience_tests.execution.injectors.base import DriverNotAvailable
from tests.test_physical_backup import NODE, PROFILE, FakeAdapter, df

CATALOG = load_catalog().scenarios
I06C, I06A = CATALOG["NL-N-I06c"], CATALOG["NL-N-I06a"]


def raw() -> dict[str, Any]:
    return yaml.safe_load((CATALOG_ROOT / "NL" / "NL-N-I06c.yaml").read_text())


# --- the scenario and the schema ------------------------------------------------------------------

def test_6c_is_6a_limited_to_a_quarter_of_the_cores_with_the_plans_lines():
    p = I06C.fault.physical_backup
    assert I06C.fault.type == "physical_backup" and p.cpu_share == 0.25 and p.process_max is None
    assert "physical_backup_repo" in I06C.needs_infra
    for line in ("customer_tps_lost_pct <= 30", "oltp_p99_ratio <= 2", "customer_type_p99_ratio_max <= 2",
                 "backup_cpu_limited == true", "backup_restorable == true", "rto_to_slo_s <= 60",
                 "structural_integrity_errors == 0"):
        assert line in I06C.accept
    assert I06A.fault.physical_backup.cpu_share is None and I06A.fault.physical_backup.process_max == 1
    assert "backup_cpu_limited == true" not in I06A.accept


def test_process_max_left_empty_needs_a_cpu_share_and_the_share_is_a_fraction():
    r = raw()
    r["fault"]["physical_backup"].pop("cpu_share")
    with pytest.raises(ValidationError, match="only with cpu_share"):
        Scenario.model_validate(r)
    for bad in (0, 1.5):
        r = raw()
        r["fault"]["physical_backup"]["cpu_share"] = bad
        with pytest.raises(ValidationError):
            Scenario.model_validate(r)


@pytest.mark.parametrize("cores, share, expected", [(8, 0.25, (2, "6-7")), (16, 0.25, (4, "12-15")),
                                                    (6, 0.25, (1, "5")), (2, 0.25, (1, "1")), (1, 0.25, (1, "0")),
                                                    (8, 1.0, (8, "0-7"))])
def test_the_allowed_cores_are_a_share_of_the_targets_at_least_one_the_highest_numbered(cores, share, expected):
    assert drv.allowed_cpus(cores, share) == expected


def test_tasksets_lists_and_lines_are_read_exactly():
    assert drv.parse_cpu_list("6-7") == {6, 7} and drv.parse_cpu_list("0-2,6") == {0, 1, 2, 6}
    text = "pid 4711's current affinity list: 6,7\npid 4712's current affinity list: 0-7\nnoise\n"
    assert drv.parse_affinities(text) == [{"pid": 4711, "cpus": [6, 7]}, {"pid": 4712, "cpus": [0, 1, 2, 3, 4, 5, 6, 7]}]


# --- the adapter ----------------------------------------------------------------------------------

def test_the_backup_runs_under_the_drivers_prefix_as_the_clusters_os_user():
    cmd = PostgreSQLAdapter(NODE).physical_backup_command("T1", 2, ["/usr/bin/taskset", "-c", "6-7"])
    assert "-u postgres -- /usr/bin/taskset -c 6-7 /usr/bin/pgbackrest --stanza=resilience" in cmd
    assert "--process-max=2" in cmd and cmd.rstrip().endswith("backup")
    assert "taskset" not in PostgreSQLAdapter(NODE).physical_backup_command("T1", 1)


# --- the driver -----------------------------------------------------------------------------------

def cpu_host(cores: str = "8\n", affinity: str = "pid 4711's current affinity list: 6,7\npid 4712's current affinity list: 6-7\n"):
    class Host:
        commands: list[str] = []

        def __init__(self, *a, **k) -> None:
            self.release = asyncio.Event()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return None

        async def connect(self):
            return None

        async def close(self):
            self.release.set()

        async def run(self, command, timeout_s, check=True):
            Host.commands.append(command)
            if command.startswith("systemctl"):
                return SimpleNamespace(exit_status=0, stdout="active\n", stderr="")
            if command.startswith(drv.NPROC):
                return SimpleNamespace(exit_status=0, stdout=cores, stderr="")
            if command.startswith("for p in"):
                return SimpleNamespace(exit_status=0, stdout=affinity, stderr="")
            await asyncio.wait_for(self.release.wait(), timeout=timeout_s)      # the backup job
            return SimpleNamespace(exit_status=0, stdout="", stderr="")
    return Host


def driver(outputs: dict[str, tuple[int, str]] | None = None, fake: FakeAdapter | None = None):
    d = drv.OsSshPhysicalBackupDriver(PROFILE, "physical_backup")
    d.configure(I06C.fault, None, fake or FakeAdapter(sessions_after=1))
    ran: list[tuple[list[str], str | None]] = []

    async def run(node, argv, user=None, timeout_s=30.0):
        ran.append((argv, user))
        code, out = {"/usr/bin/df": df(10**13), **(outputs or {})}.get(argv[0], (0, ""))
        return SimpleNamespace(exit_status=code, stdout=out, stderr="no permission" if code else "")
    d._run = run
    return d, ran


def test_preflight_reads_the_cores_and_proves_the_os_user_can_run_under_taskset(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", cpu_host())
    d, ran = driver()
    pre = asyncio.run(d.preflight(NODE))
    assert pre["cpu_limit"] == {"cores_total": 8, "cores_allowed": 2, "cpus": "6-7", "share": 0.25}
    assert pre["process_max"] == 2
    assert (["/usr/bin/taskset", "-c", "6-7", "/usr/bin/true"], "postgres") in ran


def test_without_taskset_or_a_readable_core_count_the_run_is_refused_before_the_fault(monkeypatch):
    monkeypatch.setattr(drv, "RemoteHost", cpu_host())
    d, _ = driver({"/usr/bin/taskset": (1, "")})
    with pytest.raises(DriverNotAvailable, match="cannot run a program under /usr/bin/taskset"):
        asyncio.run(d.preflight(NODE))
    monkeypatch.setattr(drv, "RemoteHost", cpu_host(cores="nproc: not found\n"))
    d, _ = driver()
    with pytest.raises(DriverNotAvailable, match="CPU cores .* could not be read"):
        asyncio.run(d.preflight(NODE))


def inject_with(monkeypatch, affinity: str):
    monkeypatch.setattr(drv, "RemoteHost", cpu_host(affinity=affinity))
    monkeypatch.setattr(drv, "SESSIONS_POLL_S", 0.01)
    monkeypatch.setattr(drv, "AFFINITY_WAIT_S", 0.05)
    monkeypatch.setattr(drv, "END_WAIT_S", 0.05)
    d, _ = driver()

    async def go():
        pre = await d.preflight(NODE)
        detail = await d.inject(NODE)
        confirm = await d.confirm(NODE, {"inject": detail})
        await d.revert(NODE, {"preflight": pre, "inject": detail})
        return pre, detail, confirm
    return asyncio.run(go())


def test_the_backup_is_pinned_and_every_running_backup_process_is_checked(monkeypatch):
    pre, detail, confirm = inject_with(monkeypatch, "pid 4711's current affinity list: 6,7\npid 4712's current affinity list: 6-7\n")
    assert detail["command"] == f"/usr/bin/taskset -c 6-7 pgbackrest backup {pre['token']} 2"
    assert detail["cpu_limit"]["limited"] is True and len(detail["cpu_limit"]["processes"]) == 2
    assert confirm["cpu_limit"] == detail["cpu_limit"]


def test_a_backup_process_outside_the_allowed_cores_or_none_found_is_not_limited(monkeypatch):
    _, detail, _ = inject_with(monkeypatch, "pid 4711's current affinity list: 6,7\npid 4712's current affinity list: 0-7\n")
    assert detail["cpu_limit"]["limited"] is False
    _, detail, _ = inject_with(monkeypatch, "")
    assert detail["cpu_limit"]["limited"] is False and detail["cpu_limit"]["processes"] == []


# --- the behaviour --------------------------------------------------------------------------------

def behaviour(cpu_limit):
    ctx = SimpleNamespace(scenario=I06C, node=NODE, facts={"fault_confirmation": {"cpu_limit": cpu_limit}},
                          not_measured={}, disclosures=[])
    return fpb.PhysicalBackupFault(ctx), ctx


def test_the_limit_counts_only_when_every_backup_process_was_seen_within_it():
    b, _ = behaviour({"allowed": [6, 7], "processes": [{"pid": 1, "cpus": [6, 7]}], "limited": True})
    assert b._cpu_limited() == {"backup_cpu_limited": True, "backup_cpu_cores": 2}
    b, _ = behaviour({"allowed": [6, 7], "processes": [{"pid": 1, "cpus": [0, 1, 2, 3, 4, 5, 6, 7]}], "limited": False})
    assert b._cpu_limited()["backup_cpu_limited"] is False
    for nothing in (None, {"allowed": [6, 7], "processes": [], "limited": False}):
        b, ctx = behaviour(nothing)
        assert b._cpu_limited() == {"backup_cpu_limited": NOT_MEASURED} and "affinity" in ctx.not_measured["backup_cpu_limited"]


def test_the_limit_is_disclosed_and_shown_in_the_summary():
    b, ctx = behaviour(None)
    asyncio.run(b.after_inject({"process_max": 2, "cpu_limit": {"allowed": [6, 7]}}))
    assert any("pinned to 2 of the target's cores" in d and "archive-push" in d for d in ctx.disclosures)
    lines = fpb.PhysicalBackupFault.summary_lines({
        "facts": {"backup_job": {"exit_status": 0}, "physical_backup_check": {}},
        "measured": {"backup_cpu_limited": True, "backup_cpu_cores": 2}, "scenario": {"id": "NL-N-I06c"}})
    assert any("NL-N-I06c" in line for line in lines) and any("pinned to 2 cores" in line for line in lines)
