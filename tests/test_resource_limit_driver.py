"""The resource-limit driver (NL-N-E01, spec 015) against a fake target: the guard, leftover limits,
the commands it sends, the read-back, the removal, and the kill switch."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from catalog.schema import Fault
from resilience_tests.control.profile import load_profile
from resilience_tests.execution import injectors  # noqa: F401  (registers drivers)
from resilience_tests.execution.injectors import resource_limit as rl_mod
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultNotLanded, resolve, resolve_by_name
from resilience_tests.execution.remote import RemoteResult

PROFILE = load_profile("e2-u22-3")
NODE = PROFILE.nodes[0]
UNIT = NODE.service
CG = f"/system.slice/{UNIT}"
CPU_STAT = "usage_usec {u}\nuser_usec 1\nsystem_usec 1\nnr_periods {p}\nnr_throttled {t}\nthrottled_usec {tu}\n"


class Target:
    """The target's unit as the commands see it; set-property changes it like systemd would."""

    def __init__(self) -> None:
        self.active = "active"
        self.pid_cgroup = CG
        self.pid = "1926180"
        self.cpu_max = "max 100000\n"
        self.io_max = ""
        self.cpu_prop = "infinity"
        self.iops_prop = ""
        self.throttled = 0
        self.grow_after_clear = 0
        self.apply_ignored = False     # set-property "succeeds" but the kernel file does not change
        self.clear_ignored = False
        self.set_exit = 0
        self.calls: list[str] = []

    def run(self, command: str) -> RemoteResult:
        self.calls.append(command)
        if " is-active " in command:
            return RemoteResult(0 if self.active == "active" else 3, self.active, "")
        if "show -p ControlGroup" in command:
            return RemoteResult(0, CG if self.active == "active" else "", "")
        if "show -p CPUQuotaPerSecUSec" in command:
            return RemoteResult(0, f"CPUQuotaPerSecUSec={self.cpu_prop}\nIOWriteIOPSMax={self.iops_prop}\n", "")
        if "postmaster.pid" in command:
            return RemoteResult(0, self.pid, "") if self.pid else RemoteResult(1, "", "Permission denied")
        if command.startswith("cat /proc/"):
            return RemoteResult(0, f"0::{self.pid_cgroup}\n", "")
        if command.startswith("cat ") and self.active != "active":
            return RemoteResult(1, "", "No such file or directory")
        if "cpu.max" in command:
            return RemoteResult(0, self.cpu_max, "")
        if "io.max" in command:
            return RemoteResult(0, self.io_max, "")
        if "cpu.stat" in command:
            return RemoteResult(0, CPU_STAT.format(u=10, p=10, t=self.throttled, tu=0), "")
        if command.startswith("ls -1 "):
            return RemoteResult(2, "", "No such file or directory")
        if "set-property" in command:
            if self.set_exit:
                return RemoteResult(self.set_exit, "", "Access denied")
            if "CPUQuota=" in command and "CPUQuota= " in command + " " and "IOWriteIOPSMax=" in command \
                    and "IOWriteIOPSMax=/" not in command:
                if not self.clear_ignored:
                    self.cpu_max, self.io_max, self.cpu_prop, self.iops_prop = "max 100000\n", "", "infinity", ""
                self.throttled += self.grow_after_clear
                return RemoteResult(0, "", "")
            if not self.apply_ignored:
                if "CPUQuota=" in command:
                    pct = int(command.split("CPUQuota=")[1].split("%")[0])
                    self.cpu_max = f"{pct * 1000} 100000\n"
                    self.cpu_prop = f"{pct * 10}ms"
                else:
                    iops = int(command.rsplit(" ", 1)[1].strip("'"))
                    self.io_max = f"253:0 rbps=max wbps=max riops=max wiops={iops}\n"
                    self.iops_prop = f"/var/lib/resilience/pgdata {iops}"
            return RemoteResult(0, "", "")
        return RemoteResult(0, "", "")


@pytest.fixture
def target(monkeypatch: pytest.MonkeyPatch) -> Target:
    t = Target()

    class Host:
        def __init__(self, *a: Any, **k: Any) -> None:
            pass

        async def __aenter__(self) -> Host:
            return self

        async def __aexit__(self, *a: Any) -> None:
            return None

        async def run(self, command: str, *, timeout_s: float, check: bool = True) -> RemoteResult:
            return t.run(command)

    monkeypatch.setattr(rl_mod, "RemoteHost", Host)
    monkeypatch.setattr(rl_mod, "QUIET_CHECK_S", 0.0)
    return t


def driver(block: dict[str, Any]) -> rl_mod.OsSshResourceLimitDriver:
    fault = Fault.model_validate({"type": "resource_limit", "section": "os_ssh", "target": "primary",
                                  "duration": 360, "resource_limit": block})
    d = resolve(fault, PROFILE)
    assert isinstance(d, rl_mod.OsSshResourceLimitDriver)
    d.configure(fault, None, None)
    return d


CPU50 = {"resource": "cpu", "level_pct": 50}
DISK600 = {"resource": "disk_write_iops", "write_iops": 600}


def run(coro: Any) -> Any:
    return asyncio.run(coro)


# --- US1: preflight, the guard, the command, the read-back ----------------------------------------


def test_preflight_records_the_unit_with_no_limit(target: Target) -> None:
    pre = run(driver(CPU50).preflight(NODE))
    assert pre["control_group"] == CG and pre["postmaster_pid"] == 1926180
    assert pre["cpu_max_before"].strip() == "max 100000" and pre["io_max_before"] == ""


@pytest.mark.parametrize(("change", "message"), [
    ({"pid_cgroup": "/user.slice/user-5037.slice/session-74.scope"}, "not in the unit's cgroup"),
    ({"pid": ""}, "pid could not be read"),
    ({"active": "inactive"}, "is not active"),
    ({"cpu_max": "50000 100000\n"}, "already in force.*cpu.max 50000 100000"),
    ({"io_max": "253:0 rbps=max wbps=max riops=max wiops=600\n"}, "already in force.*wiops=600"),
    ({"cpu_prop": "500ms"}, "already in force.*CPUQuotaPerSecUSec=500ms"),
])
def test_preflight_refuses(target: Target, change: dict[str, Any], message: str) -> None:
    for k, v in change.items():
        setattr(target, k, v)
    with pytest.raises(DriverNotAvailable, match=message):
        run(driver(CPU50).preflight(NODE))
    assert not any("set-property" in c for c in target.calls)


def test_inject_sends_one_runtime_property_through_sudo_without_a_shell(target: Target) -> None:
    detail = run(driver(CPU50).inject(NODE))
    sets = [c for c in target.calls if "set-property" in c]
    assert sets == [f"sudo -- /usr/bin/systemctl set-property --runtime {UNIT} CPUQuota=50%"]
    assert "sh -c" not in sets[0]
    assert detail["applied"] is True and detail["cpu_max_applied"].strip() == "50000 100000"
    assert detail["limit_pct"] == 50 and "t0_mono_ns" in detail


def test_inject_uses_the_derived_level_and_aiming_none_keeps_no_stale_level(target: Target) -> None:
    d = driver({"resource": "cpu", "level_of_measured_use": 0.8})
    d.aim_at({"limit_pct": 104})
    assert run(d.inject(NODE))["cpu_max_applied"].strip() == "104000 100000"
    d.aim_at(None)
    with pytest.raises(DriverNotAvailable, match="no level"):
        run(d.inject(NODE))


def test_inject_runs_the_guard_first(target: Target) -> None:
    target.pid_cgroup = "/system.slice/pg17-community-resilience.service"
    with pytest.raises(FaultNotLanded, match="guard"):
        run(driver(CPU50).inject(NODE))
    assert not any("set-property" in c for c in target.calls)


def test_a_limit_that_does_not_read_back_is_removed_and_not_landed(target: Target) -> None:
    target.apply_ignored = True
    with pytest.raises(FaultNotLanded, match="not in force") as exc:
        run(driver(CPU50).inject(NODE))
    assert exc.value.detail["applied"] is False
    assert any("CPUQuota= IOWriteIOPSMax=" in c for c in target.calls)      # removed again


def test_sudo_refusing_is_not_landed(target: Target) -> None:
    target.set_exit = 1
    with pytest.raises(FaultNotLanded, match="exit 1"):
        run(driver(CPU50).inject(NODE))


def test_confirm_reports_the_read_back() -> None:
    d = rl_mod.OsSshResourceLimitDriver(PROFILE, "resource_limit")
    assert run(d.confirm(NODE, {"inject": {"applied": True}}))["fault_confirmed"] is True
    assert run(d.confirm(NODE, {"inject": {}}))["fault_confirmed"] is None


# --- US2: removal and the kill switch -------------------------------------------------------------


def test_revert_clears_and_verifies(target: Target) -> None:
    d = driver(CPU50)
    run(d.inject(NODE))
    out = run(d.revert(NODE))
    assert out["cpu_max_after"].strip() == "max 100000" and out["limits_left"] == []
    assert out["throttled_growth_after"] == 0


def test_revert_is_idempotent(target: Target) -> None:
    out = run(rl_mod.OsSshResourceLimitDriver(PROFILE, "resource_limit").revert(NODE))
    assert out["limits_left"] == []


def test_revert_raises_when_a_limit_still_reads_back(target: Target) -> None:
    run(driver(CPU50).inject(NODE))
    target.clear_ignored = True
    with pytest.raises(RuntimeError, match="still reads back.*cpu.max 50000 100000"):
        run(rl_mod.OsSshResourceLimitDriver(PROFILE, "resource_limit").revert(NODE))


def test_revert_reports_throttling_still_growing(target: Target) -> None:
    run(driver(CPU50).inject(NODE))
    target.grow_after_clear = 0
    target.throttled = 7

    def grow(command: str, original=target.run) -> RemoteResult:
        if "cpu.stat" in command:
            target.throttled += 3
        return original(command)
    target.run = grow  # type: ignore[method-assign]
    assert run(rl_mod.OsSshResourceLimitDriver(PROFILE, "resource_limit").revert(NODE))["throttled_growth_after"] == 3


def test_revert_after_the_database_restarted_in_the_hold(target: Target) -> None:
    run(driver(CPU50).inject(NODE))
    target.pid = "2000001"                 # a new postmaster, still in the unit
    assert run(rl_mod.OsSshResourceLimitDriver(PROFILE, "resource_limit").revert(NODE))["limits_left"] == []


def test_revert_when_the_unit_is_stopped_checks_the_properties(target: Target) -> None:
    run(driver(CPU50).inject(NODE))
    target.active = "inactive"
    out = run(rl_mod.OsSshResourceLimitDriver(PROFILE, "resource_limit").revert(NODE))
    assert out["limits_left"] == [] and out["cpu_quota_property_after"] == "infinity"


def test_the_kill_switch_finds_this_driver_by_name() -> None:
    d = resolve_by_name("os_ssh", "os_ssh", PROFILE, "resource_limit")
    assert isinstance(d, rl_mod.OsSshResourceLimitDriver)
    from resilience_tests.execution.injectors.process import OsSshProcessDriver
    assert isinstance(resolve_by_name("os_ssh", "os_ssh", PROFILE, ""), OsSshProcessDriver)   # fallback unchanged


# --- US3: the disk limit -------------------------------------------------------------------------


def test_the_disk_limit_names_the_data_directory_as_one_argument(target: Target) -> None:
    detail = run(driver(DISK600).inject(NODE))
    sets = [c for c in target.calls if "set-property" in c]
    assert sets == [f"sudo -- /usr/bin/systemctl set-property --runtime {UNIT} "
                    f"'IOWriteIOPSMax={NODE.pgdata} 600'"]
    assert detail["device"] == "253:0" and detail["applied"] is True


def test_a_disk_limit_that_does_not_read_back_is_removed(target: Target) -> None:
    target.apply_ignored = True
    with pytest.raises(FaultNotLanded, match="expected one device at wiops=600"):
        run(driver(DISK600).inject(NODE))
