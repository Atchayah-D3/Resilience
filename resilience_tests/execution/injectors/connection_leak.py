"""OS/SSH-section driver for a leaking application module (fault type connection_leak, NL-N-I02).

The fault lives inside the database: it is applied and reverted through the run's database adapter,
as the environment's leak login the plan names (node.leak, or node.idle_leak for 2a), and every leak connection carries an application_name,
so the kill switch can end them from a fresh process after a harness crash. The catalog's
fault.connection_leak states the rules; the numbers come from the target:

  limit      the leak login's CONNECTION LIMIT, read before the fault
  warehouse  open transactions (2b): the highest warehouse the clerks use; the control run (2d): the
             first one no clerk uses -- from the TPC-C layout the workload handed to the adapter
  cap        storm (2c): login attempts in flight at most the free slots left once the leak's
             limit and the probe are counted, minus 2
  processes  storm (2c): one storm process per harness CPU but CORES_KEPT (the workload driver and the
             harness keep those), and only as many as can each have IN_FLIGHT_EACH attempts in flight.
             The cap is shared between them as evenly as it goes (split_cap)

  preflight  the service is running, the login is named and limited, no leak session of an earlier
             run is left
  inject     the adapter starts the leak (open transactions: once every session holds its rows)
  confirm    per mode, from the adapter's records and 1-second samples (confirm_leak)
  revert     every leak connection closed, every tagged session ended on the server. Idempotent.
"""

from __future__ import annotations

import os
import shlex
import time
from collections.abc import Mapping
from typing import Any

from catalog.schema import ConnectionLeak, Fault, Repeat
from resilience_tests.adapters.base import BaseDatabaseAdapter
from resilience_tests.control.profile import EnvProfile, Node
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultInjector, FaultNotLanded, register
from resilience_tests.execution.injectors.os_ssh import SSH_TIMEOUT_S
from resilience_tests.execution.remote import RemoteHost

q = shlex.quote
CONFIRM_WITHIN_S = 10.0       # 2b/2d: every leaked session seen holding its rows (2b: a clerk blocked) this soon
RATE_REACHED = 0.90           # 2c: each level's attempt rate at least this share of its target (NEEDS SIGN-OFF)
PROBE_SLOTS = 1               # the new-connection probe holds one slot while it connects
CAP_MARGIN = 2                # storm in flight at most the free slots minus this
CORES_KEPT = 1                # harness CPUs the storm leaves to the workload driver and the harness itself
IN_FLIGHT_EACH = 2            # attempts in flight each storm process gets at least: one it sends at the
                              # pilot's rate, one spare to catch up when the database answers slower


def leak_endpoint(node: Node, login: str) -> Any:
    """The node's leak login by the plan's name: `leak` (node.leak) or `idle_leak` (node.idle_leak)."""
    return node.leak if login == "leak" else node.idle_leak


def as_int(value: Any) -> int | None:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return None


def free_after_leak(slots: Mapping[str, Any], limit: int) -> int:
    """Slots still free for everyone else once the leak holds its whole limit and the probe one."""
    return int(slots["usable"]) - int(slots["client_backends"]) - limit - PROBE_SLOTS


def storm_cap(free: int) -> int:
    return max(1, free - CAP_MARGIN)


def harness_cpus() -> int:
    """The harness host's CPUs (the storm processes run here, beside the workload driver)."""
    return os.cpu_count() or 1


def storm_processes(cpus: int, cap: int) -> int:
    """2c: how many storm processes -- one per harness CPU but CORES_KEPT, each on a core of its own (an
    event loop uses at most one), and only as many as can each have IN_FLIGHT_EACH attempts in flight.
    On 12 Dec 2026 4 slots were split 2 + 1 + 1: the two processes with one attempt could send only as
    fast as the database answered, which was slower with the customers running, and the top level
    reached 79% of its rate."""
    return max(1, min(cpus - CORES_KEPT, cap // IN_FLIGHT_EACH))


def split_cap(cap: int, processes: int) -> list[int]:
    """The attempts in flight each storm process may have: the cap shared as evenly as it goes, so
    together they never have more than the cap (4 among 3: [2, 1, 1])."""
    base, extra = divmod(cap, processes)
    return [base + (1 if i < extra else 0) for i in range(processes)]


def choose_warehouse(plan: ConnectionLeak, layout: Mapping[str, Any] | None) -> int | None:
    """The warehouse whose district rows the open transactions lock: `active` the highest one the
    clerks use, `unused` the first one no clerk uses; None when the layout has none."""
    layout = layout or {}
    if plan.warehouse == "active":
        active = layout.get("active_warehouses") or layout.get("warehouses")
        return int(active) if active else None
    extra = layout.get("extra_warehouses")
    return int(extra[0]) if extra else None


def _within(samples: list[dict[str, Any]], start_ns: int, seconds: float) -> list[dict[str, Any]]:
    end = start_ns + int(seconds * 1e9)
    return [s for s in samples if start_ns <= int(s.get("t_mono_ns", 0)) <= end]


def confirm_leak(state: Mapping[str, Any], plan: ConnectionLeak,
                 within_s: float = CONFIRM_WITHIN_S) -> dict[str, Any]:
    """Independent evidence that the leak happened as the scenario states, from the adapter's records
    and samples. {"fault_confirmed": True/False/None, ...}; None when nothing was started."""
    if not state.get("started"):
        return {"fault_confirmed": None, "note": "the leak was never started in this process"}
    limit = int(state.get("limit") or 0)
    attempts = list(state.get("attempts") or [])
    opened = int(state.get("opened") or 0)
    if plan.mode == "idle":
        made = len(attempts)
        ok = opened >= limit and made >= limit + plan.extra_attempts
        return {"fault_confirmed": ok, "opened": opened, "attempts": made, "limit": limit,
                "note": None if ok else f"{opened} of {limit} connections opened, {made} of "
                                        f"{limit + plan.extra_attempts} logins attempted"}
    if plan.mode == "open_transactions":
        leaked = list(state.get("leaked") or [])
        pids = {int(r["pid"]) for r in leaked}
        early = _within(list(state.get("samples") or []), int(state.get("started_mono_ns") or 0), within_s)
        holding = [s for s in early
                   if pids and pids <= {int(x["pid"]) for x in s.get("leak") or []
                                        if x.get("state") == "idle in transaction" and x.get("xid") and x.get("rows")}]
        blocked = max((int(s.get("blocked") or 0) for s in early), default=0)
        needs_blocking = plan.warehouse == "active"
        ok = len(leaked) == plan.sessions and bool(holding) and (blocked >= 1 or not needs_blocking)
        why = None if ok else (f"{len(leaked)} of {plan.sessions} leaked transactions opened" if len(leaked) != plan.sessions
                               else f"no sample within {within_s:g} s showed every leaked session idle in a transaction "
                                    "holding its rows" if not holding
                               else f"no clerk was seen blocked by a leaked session within {within_s:g} s")
        return {"fault_confirmed": ok, "leaked": len(leaked), "samples_within": len(early),
                "holding_samples": len(holding), "blocked_max_early": blocked, "note": why}
    levels = list((state.get("storm") or {}).get("levels") or [])
    reached: list[float | None] = []
    for lv in levels:
        start, end = lv.get("started_mono_ns"), lv.get("ended_mono_ns")
        target = float(lv.get("rate_target") or 0)
        if start is None or end is None or end <= start or target <= 0:
            reached.append(None)
            continue
        started = (int(lv["started"]) if lv.get("started") is not None
                   else int(lv.get("due") or 0) - int(lv.get("skipped") or 0))
        reached.append(round(started / ((end - start) / 1e9) / target, 4))
    complete = len(levels) == len(plan.storm_levels) and all(r is not None for r in reached)
    ok = opened >= limit and complete and all(r >= RATE_REACHED for r in reached if r is not None)
    why = None if ok else (f"{opened} of {limit} connections filled" if opened < limit
                           else f"{len(levels)} of {len(plan.storm_levels)} storm levels ran" if not complete
                           else f"an attempt rate below {RATE_REACHED:.0%} of its target: {reached}")
    return {"fault_confirmed": ok, "opened": opened, "levels": len(levels), "rate_reached": reached, "note": why}


class OsSshConnectionLeakDriver(FaultInjector):
    fault_types = frozenset({"connection_leak"})
    driver_name = "os_ssh"

    def __init__(self, profile: EnvProfile, fault_type: str) -> None:
        super().__init__(profile, fault_type)
        self.plan: ConnectionLeak | None = None
        self.limit: int | None = None
        self.warehouse: int | None = None

    def configure(self, fault: Fault, repeat: Repeat | None, adapter: BaseDatabaseAdapter | None) -> None:
        super().configure(fault, repeat, adapter)
        self.plan = fault.connection_leak

    async def preflight(self, node: Node) -> dict[str, Any]:
        if self.plan is None:
            raise DriverNotAvailable("connection_leak needs the scenario's fault.connection_leak")
        endpoint = leak_endpoint(node, self.plan.login)
        if endpoint is None:
            raise DriverNotAvailable(f"{node.name}: the environment names no leak login {self.plan.login!r} "
                                     f"(node.{self.plan.login})")
        async with RemoteHost(node.ssh) as host:
            active = (await host.run(f"systemctl is-active {q(node.service)}",
                                     timeout_s=SSH_TIMEOUT_S, check=False)).stdout.strip()
        if active != "active":
            raise DriverNotAvailable(f"{node.name}: service {node.service} is {active!r}")
        adapter = self._database_adapter(node)
        left = await adapter.leak_leftovers()
        if left.get("sessions"):
            raise DriverNotAvailable(f"{left['sessions']} leak session(s) of an earlier run are still open")
        settings = await adapter.observe_leak_settings(login=self.plan.login)
        limit = as_int(settings.get("role_connection_limit"))
        if limit is None or limit < 1:
            raise DriverNotAvailable(f"the leak login {endpoint.user!r} has no connection limit "
                                     f"({settings.get('role_connection_limit')!r})")
        self.limit = limit
        if self.plan.mode == "open_transactions":
            self.warehouse = choose_warehouse(self.plan, adapter.tpcc_layout())
            if self.warehouse is None:
                raise DriverNotAvailable(f"connection_leak: the TPC-C layout has no {self.plan.warehouse} warehouse")
        return {"service": node.service, "login": endpoint.user, "limit": limit, "plan": self.plan.model_dump(),
                "warehouse": self.warehouse}

    async def inject(self, node: Node) -> dict[str, Any]:
        if self.plan is None or self.limit is None:
            raise DriverNotAvailable("connection_leak: preflight must run first")
        adapter = self._database_adapter(node)
        slots = await adapter.leak_slots()
        free = free_after_leak(slots, self.limit)
        cap = storm_cap(free)
        caps = split_cap(cap, storm_processes(harness_cpus(), cap)) if self.plan.mode == "storm" else None
        detail = dict(await adapter.start_leak(
            mode=self.plan.mode, limit=self.limit, step_s=self.plan.step_s, extra_attempts=self.plan.extra_attempts,
            sessions=self.plan.sessions, warehouse=self.warehouse, in_flight_cap=cap, login=self.plan.login,
            **({"storm_caps": caps} if caps else {})))
        if not detail.get("supported"):
            raise FaultNotLanded(f"leak not started: {detail.get('error')}", detail)
        detail.setdefault("t0_mono_ns", time.monotonic_ns())
        detail.update(action="connection_leak", slots_before=slots, free_after_leak=free,
                      **({"harness_cpus": harness_cpus()} if caps else {}))
        return detail

    async def confirm(self, node: Node, detail: Mapping[str, Any]) -> dict[str, Any]:
        if self.plan is None:
            return {"fault_confirmed": None, "note": "connection_leak: no plan"}
        return confirm_leak(await self._database_adapter(node).leak_state(), self.plan)

    async def revert(self, node: Node, detail: Mapping[str, Any] | None = None) -> dict[str, Any]:
        return await self._database_adapter(node).revert_leak()


register("os_ssh", OsSshConnectionLeakDriver)
