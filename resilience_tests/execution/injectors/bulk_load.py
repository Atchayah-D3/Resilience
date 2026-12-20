"""OS/SSH-section driver for a big data import (fault type bulk_load, NL-N-I05a, spec 013).

The fault lives inside the database: it is applied and reverted through the run's database adapter,
as the environment's loader login (node.loader). Every loader connection carries an application_name
and the load table lives in a harness schema of its own, so the kill switch can end the one and drop
the other from a fresh process after a harness crash. The catalog's fault.bulk_load states the rules;
the numbers come from the target and the pilot:

  WAL target  wal_target_x_max_wal_size x the server's max_wal_size (read, never typed in)
  row cap     at most fault.bulk_load.row_cap, and at most row_cap_margin x the rows the pilot says
              the WAL target needs (run_row_cap), so the disk guard's worst case is what can be written

  preflight  the service is running, the login is named, the data file is the one the scenario
             names; what an earlier run left (loader sessions, the load table) is removed
  inject     the load table is made (dropping a leftover), then the loader's one COPY starts
  confirm    from the load's own record (confirm_load): the COPY committed with rows, and the
             server's requested-checkpoint counter rose by forced_checkpoints_min or more
  revert     the loader stopped (an unfinished COPY is rolled back), tagged sessions ended on the
             server, the load schema dropped. Idempotent.
"""

from __future__ import annotations

import math
import shlex
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from catalog.schema import BulkLoad, Fault, Repeat
from resilience_tests.adapters.base import BaseDatabaseAdapter
from resilience_tests.control.profile import EnvProfile, Node
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultInjector, FaultNotLanded, register
from resilience_tests.execution.injectors.os_ssh import SSH_TIMEOUT_S
from resilience_tests.execution.remote import RemoteHost
from resilience_tests.execution.workload.load_file import data_paths, file_problem, read_json

q = shlex.quote
PILOT_FILE = "bulk-load-pilot.json"


def as_int(value: Any) -> int | None:
    try:
        return int(float(str(value)))
    except (TypeError, ValueError):
        return None


def wal_target_bytes(plan: BulkLoad, max_wal_size_bytes: int) -> int:
    return int(plan.wal_target_x_max_wal_size * max_wal_size_bytes)


def run_row_cap(plan: BulkLoad, max_wal_size_bytes: int | None, wal_bytes_per_row: float | None) -> int:
    """The most rows this run may send: the catalog's cap, and at most row_cap_margin x the rows the
    pilot's WAL per row says the WAL target needs."""
    if not max_wal_size_bytes or not wal_bytes_per_row or wal_bytes_per_row <= 0:
        return plan.row_cap
    needed = wal_target_bytes(plan, max_wal_size_bytes) / float(wal_bytes_per_row)
    return max(1, min(plan.row_cap, math.ceil(plan.row_cap_margin * needed)))


def requested(counters: Mapping[str, Any] | None) -> int | None:
    value = (counters or {}).get("requested")
    return None if value is None else int(value)


def table_kind(plan: BulkLoad) -> str:
    """The harness table a plan loads: the indexed load table (import) or the plain staging table (reload)."""
    return "staging" if plan.mode == "reload" else "import"


def pilot_figures(record: Mapping[str, Any], plan: BulkLoad) -> dict[str, Any]:
    """The pilot's figures for the plan's table: the node's record (import) or its `staging` part (reload)."""
    return dict(record.get("staging") or {}) if plan.mode == "reload" else dict(record)


def confirm_rounds(state: Mapping[str, Any], plan: BulkLoad) -> dict[str, Any]:
    """5b: the reload happened as the scenario states -- at least `min_rounds` rounds committed and none
    failed (a last round cancelled at the finish cap is not a failure)."""
    rounds = list(state.get("rounds") or [])
    committed = sum(1 for r in rounds if r.get("outcome") == "committed")
    failed = [r for r in rounds if r.get("outcome") in ("failed", "aborted")]
    ok = not failed and committed >= plan.min_rounds
    why = None if ok else (f"round {failed[0].get('round')} {failed[0].get('outcome')}: {failed[0].get('error')}"
                           if failed else f"{committed} round(s) committed, fewer than {plan.min_rounds}")
    return {"fault_confirmed": ok, "committed": committed >= 1, "rounds_committed": committed,
            "rounds_failed": len(failed), "rows_copied": int(state.get("rows_copied") or 0), "note": why}


def confirm_load(state: Mapping[str, Any], plan: BulkLoad) -> dict[str, Any]:
    """Independent evidence that the load happened as the scenario states, from the load's own record:
    {"fault_confirmed": True/False/None, ...}; None when nothing was started."""
    if not state.get("started"):
        return {"fault_confirmed": None, "note": "the load was never started in this process"}
    if plan.mode == "reload":
        return confirm_rounds(state, plan)
    before, after = requested(state.get("checkpoints_start")), requested(state.get("checkpoints_end"))
    forced = None if before is None or after is None else after - before
    committed = state.get("phase") == "committed"
    copied = int(state.get("rows_copied") or 0)
    ok = committed and copied >= 1 and forced is not None and forced >= plan.forced_checkpoints_min
    why = None if ok else (f"the COPY did not commit (phase {state.get('phase')}: {state.get('error')})" if not committed
                           else "the COPY committed no row" if copied < 1
                           else "the server's checkpoint counters were not read at the COPY's start and commit"
                           if forced is None
                           else f"{forced} requested checkpoint(s) during the load, fewer than "
                                f"{plan.forced_checkpoints_min}")
    return {"fault_confirmed": ok, "committed": committed, "rows_copied": copied, "forced_checkpoints_counter": forced,
            "note": why}


class OsSshBulkLoadDriver(FaultInjector):
    fault_types = frozenset({"bulk_load"})
    driver_name = "os_ssh"

    def __init__(self, profile: EnvProfile, fault_type: str) -> None:
        super().__init__(profile, fault_type)
        self.plan: BulkLoad | None = None
        self.row_cap: int | None = None

    def configure(self, fault: Fault, repeat: Repeat | None, adapter: BaseDatabaseAdapter | None) -> None:
        super().configure(fault, repeat, adapter)
        self.plan = fault.bulk_load

    def run_root(self) -> Path:
        return Path(self.profile.driver_host.run_dir)

    def pilot(self, node: Node) -> dict[str, Any]:
        assert self.plan is not None
        return pilot_figures(read_json(self.run_root() / PILOT_FILE).get(node.name) or {}, self.plan)

    async def preflight(self, node: Node) -> dict[str, Any]:
        if self.plan is None:
            raise DriverNotAvailable("bulk_load needs the scenario's fault.bulk_load")
        if getattr(node, "loader", None) is None:
            raise DriverNotAvailable(f"{node.name}: the environment names no loader login (node.loader)")
        async with RemoteHost(node.ssh) as host:
            active = (await host.run(f"systemctl is-active {q(node.service)}",
                                     timeout_s=SSH_TIMEOUT_S, check=False)).stdout.strip()
        if active != "active":
            raise DriverNotAvailable(f"{node.name}: service {node.service} is {active!r}")
        problem = file_problem(self.run_root(), self.plan.file_rows)
        if problem:
            raise DriverNotAvailable(f"{problem}; run `python -m resilience_tests.control.load_pilot --env "
                                     f"{self.profile.name}` first (it writes the file once)")
        adapter = self._database_adapter(node)
        removed = None
        left = await adapter.load_leftovers()
        if left.get("sessions") or left.get("table"):
            # harness-owned objects of an earlier run are removed again by the next run's init
            removed = {"left": left, "revert": await adapter.revert_load()}
        settings = await adapter.observe_load_settings()
        max_wal = as_int(settings.get("max_wal_size_bytes"))
        if not max_wal:
            raise DriverNotAvailable(f"max_wal_size could not be read ({settings.get('max_wal_size')!r})")
        pilot = self.pilot(node)
        # reload: one pass of the file per round, so the row cap is the file's rows
        self.row_cap = (self.plan.file_rows if self.plan.mode == "reload"
                        else run_row_cap(self.plan, max_wal, pilot.get("wal_bytes_per_row")))
        return {"service": node.service, "login": node.loader.user, "plan": self.plan.model_dump(),
                "max_wal_size_bytes": max_wal, "wal_target_bytes": wal_target_bytes(self.plan, max_wal),
                "row_cap": self.row_cap, "file": str(data_paths(self.run_root())[0]), "removed_leftovers": removed}

    async def inject(self, node: Node) -> dict[str, Any]:
        if self.plan is None or self.row_cap is None:
            raise DriverNotAvailable("bulk_load: preflight must run first")
        adapter = self._database_adapter(node)
        table = await adapter.prepare_load_table(table_kind(self.plan))
        path = data_paths(self.run_root())[0]
        detail = dict(await adapter.start_load(file_path=str(path), file_rows=self.plan.file_rows,
                                               row_cap=self.row_cap, passes_max=self.plan.passes_max,
                                               batch_rows=self.plan.batch_rows, mode=self.plan.mode))
        if not detail.get("supported"):
            raise FaultNotLanded(f"load not started: {detail.get('error')}", detail)
        detail.update(action="bulk_load", load_table=table, file=str(path))
        return detail

    async def confirm(self, node: Node, detail: Mapping[str, Any]) -> dict[str, Any]:
        if self.plan is None:
            return {"fault_confirmed": None, "note": "bulk_load: no plan"}
        return confirm_load(await self._database_adapter(node).load_state(), self.plan)

    async def revert(self, node: Node, detail: Mapping[str, Any] | None = None) -> dict[str, Any]:
        return await self._database_adapter(node).revert_load()


register("os_ssh", OsSshBulkLoadDriver)
