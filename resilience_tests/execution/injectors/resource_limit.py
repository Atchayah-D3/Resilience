"""OS/SSH-section driver for a limit on the database's service unit (fault type resource_limit,
NL-N-E01, spec 015): a CPU limit (systemd CPUQuota) or a disk-write limit (IOWriteIOPSMax), applied
at runtime only (`systemctl set-property --runtime`: gone at the next reboot) and removed by the
harness.

  guard     the unit's cgroup holds OUR postmaster: the pid in <pgdata>/postmaster.pid, read as the
            cluster's OS user, and /proc/<pid>/cgroup must name the unit's ControlGroup. The host
            runs other clusters, and this account's sudo runs one program, never a shell, so the
            guard and the limit are separate commands: the guard runs right before the limit and
            again at the read-back; the limit is set on the unit by name, so the danger is limiting
            the wrong unit, which both checks catch.
  preflight the unit is active, the guard holds, and no limit is in force (cpu.max "max", no wiops in
            io.max, the unit's properties infinity / empty); a leftover refuses.
  inject    the guard again; set the property; read the limit back from the kernel's own file
            (cpu.max / io.max) -- a value that does not match is the limit not applied: removed
            again, and FaultNotLanded.
  confirm   the limit read back in force at inject (the throttling it caused is judged by the
            fault's behaviour from its 1-second samples).
  revert    both properties cleared (`CPUQuota=` `IOWriteIOPSMax=`: no limit), read back, and the
            unit's throttled-period counter read twice 3 s apart. Idempotent; needs no scenario,
            so the kill switch reverts through it from a ledger entry alone. A limit that still
            reads back raises (the ledger entry becomes revert_failed).
"""

from __future__ import annotations

import asyncio
import shlex
import time
from collections.abc import Mapping
from typing import Any

from catalog.schema import Fault, Repeat, ResourceLimit
from resilience_tests.adapters.base import BaseDatabaseAdapter
from resilience_tests.control.profile import EnvProfile, Node
from resilience_tests.execution import cgroup
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultInjector, FaultNotLanded, register
from resilience_tests.execution.injectors.os_ssh import SSH_TIMEOUT_S
from resilience_tests.execution.remote import RemoteHost, privileged

q = shlex.quote
SYSTEMCTL = "/usr/bin/systemctl"
NO_CPU_QUOTA = "infinity"            # systemctl show -p CPUQuotaPerSecUSec, no limit
QUIET_CHECK_S = 3.0                  # after the removal: the throttled counter must not grow


async def _out(host: RemoteHost, command: str) -> tuple[int | None, str, str]:
    r = await host.run(command, timeout_s=SSH_TIMEOUT_S, check=False)
    return r.exit_status, r.stdout, r.stderr


async def read_unit_state(host: RemoteHost, node: Node) -> dict[str, Any]:
    """What the unit, its cgroup and our postmaster look like now (reads only; postmaster.pid as the
    cluster's OS user). Fields that could not be read are None with the reason under `errors`."""
    state: dict[str, Any] = {"unit": node.service, "errors": {}}
    code, out, err = await _out(host, f"{SYSTEMCTL} is-active {q(node.service)}")
    state["active"] = out.strip() or None
    code, out, err = await _out(host, f"{SYSTEMCTL} show -p ControlGroup --value {q(node.service)}")
    state["control_group"] = out.strip() or None
    code, out, err = await _out(host, f"{SYSTEMCTL} show -p CPUQuotaPerSecUSec -p IOWriteIOPSMax {q(node.service)}")
    props = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    state["cpu_quota_property"] = props.get("CPUQuotaPerSecUSec")
    state["write_iops_property"] = props.get("IOWriteIOPSMax")
    code, out, err = await _out(host, privileged(node.ssh, ["/usr/bin/head", "-1", f"{node.pgdata}/postmaster.pid"],
                                                 user=node.os_user, cwd="/tmp"))
    pid = out.strip()
    state["postmaster_pid"] = int(pid) if code == 0 and pid.isdigit() else None
    if state["postmaster_pid"] is None:
        state["errors"]["postmaster_pid"] = (err or out).strip()[:200] or f"exit {code}"
    else:
        code, out, err = await _out(host, f"cat /proc/{state['postmaster_pid']}/cgroup")
        try:
            state["pid_cgroup"] = cgroup.parse_pid_cgroup(out) if code == 0 else None
        except ValueError as exc:
            state["pid_cgroup"] = None
            state["errors"]["pid_cgroup"] = str(exc)
    directory = None
    if state["control_group"]:
        try:
            directory = cgroup.cgroup_dir(state["control_group"])
        except ValueError as exc:
            state["errors"]["control_group"] = str(exc)
    state["cgroup_dir"] = directory
    for name in ("cpu.max", "io.max", "cpu.stat"):
        key = name.replace(".", "_")
        state[key] = None
        if directory:
            code, out, err = await _out(host, f"cat {q(directory + '/' + name)}")
            if code == 0:
                state[key] = out
            else:
                state["errors"][key] = (err or out).strip()[:200] or f"exit {code}"
    code, out, err = await _out(host, f"ls -1 {q('/run/systemd/system.control/' + node.service + '.d')}")
    state["runtime_dropins"] = sorted(out.split()) if code == 0 else []     # evidence only: a cleared
    return state                                                              # property keeps its file


async def unit_state(node: Node) -> dict[str, Any]:
    """read_unit_state over a connection of its own (for the fault's behaviour at init)."""
    async with RemoteHost(node.ssh) as host:
        return await read_unit_state(host, node)


def guard_problem(state: Mapping[str, Any]) -> str | None:
    """Why the unit's cgroup cannot be shown to hold our postmaster (None: it does)."""
    if state.get("active") != "active":
        return f"the unit {state.get('unit')} is not active ({state.get('active')})"
    if not state.get("control_group"):
        return f"the unit {state.get('unit')} has no ControlGroup"
    if state.get("postmaster_pid") is None:
        return f"our postmaster's pid could not be read: {state.get('errors', {}).get('postmaster_pid')}"
    if state.get("pid_cgroup") != state.get("control_group"):
        return (f"our postmaster (pid {state.get('postmaster_pid')}) is in {state.get('pid_cgroup')!r}, not in the "
                f"unit's cgroup {state.get('control_group')!r}: the limit would not land on the database under test")
    return None


def limits_in_force(state: Mapping[str, Any]) -> list[str]:
    """Every limit the unit carries now, in words (empty: none). Unreadable files count: a limit that
    cannot be shown absent is not assumed absent."""
    found: list[str] = []
    if state.get("cpu_max") is None:
        found.append("cpu.max unreadable")
    else:
        quota, _period = cgroup.parse_cpu_max(state["cpu_max"])
        if quota is not None:
            found.append(f"cpu.max {state['cpu_max'].strip()}")
    if state.get("io_max") is None:
        found.append("io.max unreadable")
    else:
        for device, iops in cgroup.write_iops_limits(cgroup.parse_io_max(state["io_max"])).items():
            found.append(f"io.max {device} wiops={iops}")
    if state.get("cpu_quota_property") not in (None, NO_CPU_QUOTA):
        found.append(f"CPUQuotaPerSecUSec={state['cpu_quota_property']}")
    if state.get("write_iops_property"):
        found.append(f"IOWriteIOPSMax={state['write_iops_property']}")
    return found


def property_for(limit: ResourceLimit, level_pct: int | None, pgdata: str) -> str:
    if limit.resource == "cpu":
        if level_pct is None or level_pct < 1:
            raise DriverNotAvailable(f"resource_limit cpu has no level to apply ({level_pct!r})")
        return f"CPUQuota={level_pct}%"
    return f"IOWriteIOPSMax={pgdata} {limit.write_iops}"


def applied_problem(limit: ResourceLimit, level_pct: int | None, state: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """(why the read-back does not show the limit, or None; the device of a disk limit)."""
    if limit.resource == "cpu":
        want = cgroup.expected_cpu_max(int(level_pct or 0))
        got = (state.get("cpu_max") or "").strip()
        return (None if got == want else f"cpu.max reads {got!r}, expected {want!r}"), None
    limits = cgroup.write_iops_limits(cgroup.parse_io_max(state.get("io_max") or ""))
    hits = [dev for dev, iops in limits.items() if iops == limit.write_iops]
    if len(hits) != 1:
        return f"io.max shows {limits or 'no write limit'}, expected one device at wiops={limit.write_iops}", None
    return None, hits[0]


class OsSshResourceLimitDriver(FaultInjector):
    fault_types = frozenset({"resource_limit"})
    driver_name = "os_ssh"

    def __init__(self, profile: EnvProfile, fault_type: str) -> None:
        super().__init__(profile, fault_type)
        self.limit: ResourceLimit | None = None
        self._aimed_pct: int | None = None

    def configure(self, fault: Fault, repeat: Repeat | None, adapter: BaseDatabaseAdapter | None) -> None:
        super().configure(fault, repeat, adapter)
        self.limit = fault.resource_limit

    def aim_at(self, target: Mapping[str, Any] | None) -> None:
        """The CPU level the behaviour derived from the baseline ({"limit_pct": n}); None after the
        attempt (the fixed level, if any, stays)."""
        if target is None:
            self._aimed_pct = None
            return
        if set(target) != {"limit_pct"}:
            raise DriverNotAvailable(f"resource_limit can only be aimed with a level ({sorted(target)})")
        self._aimed_pct = int(target["limit_pct"])

    def level_pct(self) -> int | None:
        if self.limit is None or self.limit.resource != "cpu":
            return None
        return self._aimed_pct if self._aimed_pct is not None else self.limit.level_pct

    async def preflight(self, node: Node) -> dict[str, Any]:
        if self.limit is None:
            raise DriverNotAvailable("resource_limit: the driver was not configured with the scenario's limit")
        async with RemoteHost(node.ssh) as host:
            state = await read_unit_state(host, node)
        why = guard_problem(state)
        if why:
            raise DriverNotAvailable(f"resource_limit guard: {why}")
        leftover = limits_in_force(state)
        if leftover:
            raise DriverNotAvailable(f"resource_limit: a limit is already in force on {node.service} "
                                     f"({'; '.join(leftover)}); run the kill switch first")
        return {"unit": node.service, "control_group": state["control_group"], "postmaster_pid": state["postmaster_pid"],
                "cpu_max_before": state["cpu_max"], "io_max_before": state["io_max"],
                "runtime_dropins_before": state["runtime_dropins"]}

    async def inject(self, node: Node) -> dict[str, Any]:
        if self.limit is None:
            raise DriverNotAvailable("resource_limit: not configured; nothing was applied")
        level = self.level_pct()
        prop = property_for(self.limit, level, node.pgdata)
        async with RemoteHost(node.ssh) as host:
            before = await read_unit_state(host, node)
            why = guard_problem(before)
            if why:
                raise FaultNotLanded(f"resource_limit guard: {why}", {"changed_nothing": False, "guard": why})
            r = await host.run(privileged(node.ssh, [SYSTEMCTL, "set-property", "--runtime", node.service, prop]),
                               timeout_s=SSH_TIMEOUT_S, check=False)
            t0 = time.monotonic_ns()
            applied_wall = time.time()
            if r.exit_status != 0:
                raise FaultNotLanded(f"systemctl set-property {prop} failed (exit {r.exit_status}): "
                                     f"{(r.stderr or r.stdout).strip()[:300]}", {"property": prop})
            after = await read_unit_state(host, node)
            problem, device = applied_problem(self.limit, level, after)
            guard_after = guard_problem(after)
            detail = {"unit": node.service, "control_group": after.get("control_group"), "property": prop,
                      "resource": self.limit.resource, "limit_pct": level, "write_iops": self.limit.write_iops,
                      "postmaster_pid": after.get("postmaster_pid"), "pid_cgroup": after.get("pid_cgroup"),
                      "cpu_max_applied": after.get("cpu_max"), "io_max_applied": after.get("io_max"),
                      "device": device, "applied_at_wall_s": applied_wall, "t0_mono_ns": t0}
            if problem or guard_after:
                released = await self._clear(host, node)
                raise FaultNotLanded(f"resource_limit not in force after {prop}: {problem or guard_after}; removed "
                                     "again", {**detail, "applied": False, "released": released})
        detail["applied"] = True
        return detail

    async def confirm(self, node: Node, detail: Mapping[str, Any]) -> dict[str, Any]:
        inject = detail.get("inject") or {}
        applied = inject.get("applied")
        if not isinstance(applied, bool):
            return {"fault_confirmed": None, "note": "resource_limit: no read-back of the limit was recorded"}
        return {"fault_confirmed": applied, "limit_applied": applied, "property": inject.get("property"),
                "cpu_max_applied": inject.get("cpu_max_applied"), "device": inject.get("device")}

    async def revert(self, node: Node, detail: Mapping[str, Any] | None = None) -> dict[str, Any]:
        async with RemoteHost(node.ssh) as host:
            return await self._clear(host, node)

    async def _clear(self, host: RemoteHost, node: Node) -> dict[str, Any]:
        r = await host.run(privileged(node.ssh, [SYSTEMCTL, "set-property", "--runtime", node.service,
                                                 "CPUQuota=", "IOWriteIOPSMax="]),
                           timeout_s=SSH_TIMEOUT_S, check=False)
        if r.exit_status != 0:
            raise RuntimeError(f"systemctl set-property --runtime {node.service} CPUQuota= IOWriteIOPSMax= failed "
                               f"(exit {r.exit_status}): {(r.stderr or r.stdout).strip()[:300]}")
        first = await read_unit_state(host, node)
        await asyncio.sleep(QUIET_CHECK_S)
        second = await read_unit_state(host, node)
        left = [x for x in limits_in_force(second)
                if not (x.endswith("unreadable") and second.get("active") != "active")]
        growth = None
        if first.get("cpu_stat") and second.get("cpu_stat"):
            growth = (cgroup.parse_cpu_stat(second["cpu_stat"])["nr_throttled"]
                      - cgroup.parse_cpu_stat(first["cpu_stat"])["nr_throttled"])
        out = {"unit": node.service, "cpu_max_after": second.get("cpu_max"), "io_max_after": second.get("io_max"),
               "cpu_quota_property_after": second.get("cpu_quota_property"),
               "write_iops_property_after": second.get("write_iops_property"),
               "throttled_growth_after": growth, "removed_at_wall_s": time.time(),
               "unit_active": second.get("active"), "limits_left": left}
        if left:
            raise RuntimeError(f"resource_limit: a limit still reads back on {node.service} after removal: "
                               f"{'; '.join(left)}")
        return out


register("os_ssh", OsSshResourceLimitDriver)
