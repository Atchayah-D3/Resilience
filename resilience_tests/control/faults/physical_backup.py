"""NL-N-I06a: a full physical backup at peak, with WAL archiving -- an internal noisy neighbour whose
shared resources are the disk, the CPU and the WAL path.

The Framework's own backup row (NL-N-06: "pgBackRest full backup on the same host and volume during
peak load"; acceptance "OLTP p99 impact < 20%; backup completes; no failover triggered"), as run 6a
of docs/r5-internal-scenarios-plan.md 6.4: the environment's physical-backup tool takes a full backup
of the cluster on the target while the customers work and every finished WAL file is archived through
it. The customers must stay served, the backup must finish and be usable -- listed, verified and
restored to a scratch area where a server starts on it -- archiving must keep up, and the server must
not restart.

Unlike the logical dump (NL-N-I06b) a physical backup holds no snapshot, so nothing about cleanup is
judged; instead archiving is (no new failures, pg_wal at most 1.5x max_wal_size).

WAL archiving is switched on for the run like a scenario's server_settings (a restart before the
baseline, restored after the run, journalled for the kill switch); its command names the
environment's tool, so it comes from the node (environment_server_settings), never the catalog.
A calibration taken with the same settings is required (calibrate --with-settings-of NL-N-I06a).
"""

from __future__ import annotations

import asyncio
from typing import Any

from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults.backup import BackupAtPeakFault
from resilience_tests.control.faults.base import PhaseAbort, register_fault
from resilience_tests.execution.workload import contract

WAL_POLL_S = 15.0
VERIFY_TIMEOUT_S = 3600.0
# Framework NL-N-06: "OLTP p99 impact < 20%" -> the catalog's oltp_p99_ratio <= 1.2 (stated in the disclosures)
FRAMEWORK_P99_IMPACT = 0.20
# tables whose row count does not change under the workload: equal on the live database and the
# restored copy, or the copy is not the database
COUNT_TABLES = (contract.TPCC_WAREHOUSE, contract.TPCC_DISTRICT, contract.TPCC_ITEM)


class WalStateSampler:
    """The WAL directory's size and the archiver's counters every WAL_POLL_S (wal_archiving/wal_state)."""

    def __init__(self, adapter: Any, stream: Any, interval_s: float = WAL_POLL_S) -> None:
        self.adapter, self.stream, self.interval_s = adapter, stream, interval_s
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="WalStateSampler")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _loop(self) -> None:
        while True:
            try:
                state = {**await self.adapter.wal_state(), **await self.adapter.archiver_state()}
                self.stream.emit("wal_archiving", "wal_state", **state)
            except Exception as exc:  # noqa: BLE001 -- a missed sample is recorded, never fatal
                self.stream.emit("wal_archiving", "wal_state_unavailable", error=f"{type(exc).__name__}: {exc}"[:300])
            await asyncio.sleep(self.interval_s)


@register_fault
class PhysicalBackupFault(BackupAtPeakFault):
    fault_type = "physical_backup"
    fact_key = "physical_backup"
    job_word = "backup"
    exit_key = "backup_exit_status"

    def __init__(self, ctx: Any) -> None:
        super().__init__(ctx)
        self._archiver_at_start: dict[str, Any] | None = None
        self._server_started_at: float | None = None

    @property
    def plan(self) -> Any:
        return self.ctx.scenario.fault.physical_backup

    @classmethod
    def environment_server_settings(cls, scenario: Any, adapter: Any) -> dict[str, str]:
        # archive_command names the node's tool and stanza: environment data, not catalog data
        return adapter.physical_backup_archive_settings()

    async def observe_settings(self) -> dict[str, str]:
        # the settings that decide how WAL piles up while the backup runs: read only, compared after the run
        return await self.ctx.adapter.observe_wal_settings()

    async def check_ready(self) -> None:
        ctx = self.ctx
        if ctx.node.physical_backup is None:
            raise PhaseAbort(f"{ctx.node.name} has no physical_backup setup (infrastructure feature physical_backup_repo)")
        # after the server settings (archiving on): the tool's own check that WAL reaches the repository
        check = await ctx.adapter.physical_backup_check()
        ctx.facts["physical_backup_check"] = check
        if check.get("check_exit") != 0:
            raise PhaseAbort(f"the backup tool's check of the stanza failed (exit {check.get('check_exit')}): "
                             f"{check.get('check_output')}"[:600])
        self._archiver_at_start = await ctx.adapter.archiver_state()
        self._server_started_at = await ctx.adapter.server_started_at()
        ctx.facts["archiver_at_start"] = self._archiver_at_start
        ctx.facts["server_started_at"] = self._server_started_at

    def phase_extension_s(self, phase: str) -> float:
        if phase == "validate":
            return VERIFY_TIMEOUT_S + self.plan.restore_timeout_s
        if phase == "recovery":
            return self._recovery_extension_s()
        return super().phase_extension_s(phase)

    def samplers(self) -> list[Any]:
        return [WalStateSampler(self.ctx.adapter, self.ctx.stream)]

    async def _end_job_sessions(self) -> int:
        return await self.ctx.adapter.end_physical_backup_sessions()

    async def after_inject(self, detail: dict[str, Any]) -> None:
        ctx = self.ctx
        setup = ctx.node.physical_backup
        ctx.disclosures.append(
            f"The physical backup ({detail.get('process_max')} process(es), full, fast start) runs on the target with "
            f"the environment's tool, stanza {setup.stanza if setup else '?'}, into the repository {setup.repo_dir if setup else '?'}; "
            "the WAL is archived through the same tool for the whole run (archive_mode and archive_command set before "
            "the baseline, restored after the run).")
        limit = detail.get("cpu_limit")
        if self.plan.cpu_share is not None:
            ctx.disclosures.append(
                f"CPU limit: the backup's processes are pinned to {len((limit or {}).get('allowed') or [])} of the "
                f"target's cores ({self.plan.cpu_share:g} of them, taskset), checked on the running processes; the WAL "
                "archiving (archive-push, started by the server) is not limited.")
        ctx.disclosures.append(
            f"Customers' p99 of all transactions is judged against the Framework's NL-N-06 line (impact < "
            f"{FRAMEWORK_P99_IMPACT:.0%}, so at most {1 + FRAMEWORK_P99_IMPACT:g}x); TPS lost and each type's p99 "
            "use the logical-backup run's lines (NEEDS SIGN-OFF).")
        ctx.disclosures.append(
            "The backup counts as usable only when the tool lists it (full, not marked bad), verifies the repository, "
            "and a server started on a restore of it (to a scratch directory on the target, local connections only, "
            "archiving off) has ended its recovery and holds every TPC-C table with the live database's row counts "
            f"for {', '.join(t.split('.')[-1] for t in COUNT_TABLES)}.")

    # --- measures -----------------------------------------------------------------------------

    async def measure(self, events: list[Any]) -> dict[str, Any]:
        ctx = self.ctx
        m = await super().measure(events)           # oltp_tps_ratio, oltp_p99_ratio over the backup
        m.update(self._customer_tps_lost(m))
        m.update(self._data_growth())
        m.update(self._type_p99(events))
        m.update(self._calibrated_p99())
        if self.plan.cpu_share is not None:
            m.update(self._cpu_limited())
        disk = self._disk_read_ratio(events)
        m.update(disk)
        archive = await self._archiving(events)
        m.update(archive)
        m.update(self._confirmed(disk.get("disk_read_ratio"), archive.get("archived_during_backup")))
        finished, job = self._job_finished()
        m["backup_finished"] = finished
        if isinstance(job.get("duration_s"), (int, float)):
            m["backup_duration_s"] = job["duration_s"]
        listed = await self._listed(job)
        m.update(listed)
        m.update(await self._verified(finished))
        m.update(await self._restorable(listed.get("backup_listed") is True, job))
        m.update(await self._restarts())
        m.update(await self._leftovers())
        return m

    def _cpu_limited(self) -> dict[str, Any]:
        """cpu_share: every backup process found running was pinned to exactly the allowed cores; none
        found is not a pass (NOT_MEASURED)."""
        ctx, name = self.ctx, "backup_cpu_limited"
        limit = (ctx.facts.get("fault_confirmation") or {}).get("cpu_limit")
        if not limit or not limit.get("processes"):
            ctx.not_measured[name] = "the backup's processes and their CPU affinity were not read"
            return {name: NOT_MEASURED}
        ctx.facts["backup_cpu_affinity"] = limit
        return {name: bool(limit.get("limited")), "backup_cpu_cores": len(limit.get("allowed") or [])}

    def _confirmed(self, disk_ratio: Any, archived: Any) -> dict[str, Any]:
        """All three: the backup's sessions seen (the driver), disk reads up, WAL archived during it."""
        ctx = self.ctx
        seen = (ctx.facts.get("fault_confirmation") or {}).get("sessions_seen")
        ctx.facts["fault_confirmed_parts"] = {"sessions_seen": seen, "disk_read_ratio": disk_ratio,
                                              "disk_read_ratio_min": self.plan.disk_read_ratio_min,
                                              "archived_during_backup": archived}
        if not isinstance(seen, int) or not isinstance(disk_ratio, (int, float)) or not isinstance(archived, int):
            ctx.not_measured["fault_confirmed"] = "the backup's sessions, the disk reads or the archiving were not measured"
            return {"fault_confirmed": NOT_MEASURED}
        ctx.not_measured.pop("fault_confirmed", None)
        return {"fault_confirmed": seen > 0 and disk_ratio >= self.plan.disk_read_ratio_min and archived > 0}

    def _wal_samples(self, events: list[Any], since: int | None, until: int | None = None) -> list[dict[str, Any]]:
        return [e.data for e in events if e.source == "wal_archiving" and e.kind == "wal_state"
                and (since is None or e.t_mono_ns >= since) and (until is None or e.t_mono_ns <= until)]

    async def _archiving(self, events: list[Any]) -> dict[str, Any]:
        """Archiving kept up: no archive failure since the run's check (read now), pg_wal at most its
        multiple of max_wal_size from the backup's start on, and WAL archived during the backup."""
        ctx = self.ctx
        out: dict[str, Any] = {}
        start = self._archiver_at_start
        try:
            now = await ctx.adapter.archiver_state()
        except Exception as exc:  # noqa: BLE001 -- not readable: not measured, never a pass
            now = None
            ctx.facts["archiver_now_error"] = f"{type(exc).__name__}: {exc}"[:300]
        ctx.facts["archiver_at_validate"] = now
        if start is None or now is None:
            ctx.not_measured["archive_failures_new"] = "the archiver's counters were not read at the start and now"
            out["archive_failures_new"] = NOT_MEASURED
        else:
            out["archive_failures_new"] = max(0, now["failed_count"] - start["failed_count"])
        during = self._wal_samples(events, ctx.t0_ns, ctx.t1_ns)
        if len(during) >= 2:
            out["archived_during_backup"] = max(0, during[-1]["archived_count"] - during[0]["archived_count"])
        else:
            ctx.not_measured["archived_during_backup"] = "fewer than two archiver samples during the backup"
            out["archived_during_backup"] = NOT_MEASURED
        since = self._wal_samples(events, ctx.t0_ns)
        if since and all(s.get("max_wal_bytes") for s in since):
            ratio = max(s["wal_bytes"] / s["max_wal_bytes"] for s in since)
            out["pg_wal_ratio_max"] = round(ratio, 3)
            ctx.facts["pg_wal_bytes_max"] = max(s["wal_bytes"] for s in since)
        else:
            ctx.not_measured["pg_wal_ratio_max"] = "the WAL directory's size was not sampled from the backup's start on"
            out["pg_wal_ratio_max"] = NOT_MEASURED
        return out

    async def _listed(self, job: dict[str, Any]) -> dict[str, Any]:
        ctx = self.ctx
        token = job.get("token")
        if not token:
            ctx.not_measured["backup_listed"] = "the backup's label is not known"
            return {"backup_listed": NOT_MEASURED}
        try:
            info = await ctx.adapter.physical_backup_info(token, job.get("started_wall_s"))
        except Exception as exc:  # noqa: BLE001 -- not listed is never assumed listed
            ctx.not_measured["backup_listed"] = f"the repository could not be listed: {type(exc).__name__}: {exc}"[:300]
            return {"backup_listed": NOT_MEASURED}
        ctx.facts["backup_info"] = info
        if info.get("info_exit") != 0 or info.get("info_error"):
            ctx.not_measured["backup_listed"] = f"the repository's listing failed: {info.get('info_error')}"[:300]
            return {"backup_listed": NOT_MEASURED}
        out: dict[str, Any] = {"backup_listed": bool(info.get("found")) and info.get("type") == "full"
                               and info.get("error") is False}
        if isinstance(info.get("repo_bytes"), int):
            out["backup_repo_bytes"] = info["repo_bytes"]
        return out

    async def _verified(self, finished: bool) -> dict[str, Any]:
        ctx = self.ctx
        if not finished:
            ctx.facts["backup_verify"] = {"skipped": "the backup did not finish"}
            return {"backup_verified": False}
        try:
            v = await ctx.adapter.physical_backup_verify(VERIFY_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001 -- not verified is never assumed verified
            ctx.not_measured["backup_verified"] = f"the repository could not be verified: {type(exc).__name__}: {exc}"[:300]
            return {"backup_verified": NOT_MEASURED}
        ctx.facts["backup_verify"] = v
        return {"backup_verified": v.get("verify_exit") == 0}

    async def _restorable(self, listed: bool, job: dict[str, Any]) -> dict[str, Any]:
        """Restored to the run's scratch directory and started there: recovery ended, every TPC-C table
        present, the unchanging tables' row counts equal to the live database's. The server is stopped
        and the directory removed by the revert (_leftovers), also when this fails half-way."""
        ctx, name = self.ctx, "backup_restorable"
        label = (ctx.facts.get("backup_info") or {}).get("label")
        path = job.get("restore_path")
        if not listed or not label:
            ctx.facts["restore_check"] = {"skipped": "the backup is not listed"}
            return {name: False}
        if not path:
            ctx.not_measured[name] = "the run's restore directory is not known"
            return {name: NOT_MEASURED}
        try:
            live = await ctx.adapter.table_row_counts(list(COUNT_TABLES))
            r = await ctx.adapter.physical_restore_check(label, path, sorted(contract.TPCC_TABLES.values()),
                                                         list(COUNT_TABLES), self.plan.restore_timeout_s)
        except Exception as exc:  # noqa: BLE001 -- not restored is never assumed restorable
            ctx.not_measured[name] = f"the restore check could not run: {type(exc).__name__}: {exc}"[:300]
            return {name: NOT_MEASURED}
        r["live_counts"] = live
        ctx.facts["restore_check"] = r
        return {name: (r.get("restore_exit") == 0 and r.get("started") is True and r.get("in_recovery") is False
                       and r.get("tables_missing") == [] and r.get("counts") == live)}

    async def _restarts(self) -> dict[str, Any]:
        """The Framework's "no failover triggered", on a single server: it did not restart."""
        ctx, name = self.ctx, "server_restarts"
        if self._server_started_at is None:
            ctx.not_measured[name] = "the server's start time was not read before the fault"
            return {name: NOT_MEASURED}
        try:
            now = await ctx.adapter.server_started_at()
        except Exception as exc:  # noqa: BLE001
            ctx.not_measured[name] = f"the server's start time could not be read: {type(exc).__name__}: {exc}"[:300]
            return {name: NOT_MEASURED}
        return {name: 0 if abs(now - self._server_started_at) < 1.0 else 1}

    async def _leftovers(self) -> dict[str, Any]:
        """The revert applied here, after the restore check (cleanup's revert then finds nothing): the
        backup's sessions ended, the restored server stopped, its directory removed -- read back."""
        ctx = self.ctx
        names = ("backup_sessions_left", "restore_removed")
        try:
            _, revert = await ctx.revert_fault()
            ctx.facts["backup_revert"] = revert
            sessions = await ctx.adapter.physical_backup_sessions()
        except Exception as exc:  # noqa: BLE001 -- recorded; both measures are then not measured
            for n in names:
                ctx.not_measured[n] = f"what the backup left could not be read: {type(exc).__name__}: {exc}"[:300]
            return {n: NOT_MEASURED for n in names}
        out: dict[str, Any] = {"backup_sessions_left": len(sessions)}
        removed = revert.get("restore_removed")
        server = revert.get("restore_server") or {}
        if isinstance(removed, bool) and server.get("stopped") is not False:
            out["restore_removed"] = removed
        else:
            out["restore_removed"] = NOT_MEASURED
            ctx.not_measured["restore_removed"] = (revert.get("not_removed") or server.get("error")
                                                   or "the restore directory or its server could not be cleaned up")
        return out

    @classmethod
    def summary_lines(cls, r: dict[str, Any]) -> list[str]:
        facts = r.get("facts") or {}
        job = facts.get("backup_job")
        if job is None or "physical_backup_check" not in facts:
            return []
        m = r.get("measured") or {}
        info = facts.get("backup_info") or {}
        restore = facts.get("restore_check") or {}
        size = m.get("backup_repo_bytes")
        return [
            "",
            f"full physical backup at peak with WAL archiving ({(r.get('scenario') or {}).get('id') or 'physical_backup'}):",
            f"  backup: exit {job.get('exit_status')}{' (cap reached)' if job.get('capped') else ''}  "
            f"{m.get('backup_duration_s')} s  {round(size / 1e9, 2) if isinstance(size, int) else '?'} GB in the "
            f"repository  listed {m.get('backup_listed')} ({info.get('label')})  verified {m.get('backup_verified')}",
            f"  restore check: restored {restore.get('restore_exit')}  started {restore.get('started')}  "
            f"tables missing {restore.get('tables_missing')}  counts {restore.get('counts')} vs live {restore.get('live_counts')}",
            f"  customers: TPS lost {m.get('customer_tps_lost_pct')}%  p99 x{m.get('oltp_p99_ratio')} (all)  "
            f"worst type x{m.get('customer_type_p99_ratio_max')}  disk reads x{m.get('disk_read_ratio')}  "
            f"p99 {m.get('oltp_p99_ms')} ms = x{m.get('oltp_p99_calibrated_ratio')} the calibration's high-normal",
            *([] if "backup_cpu_limited" not in m else [
                f"  CPU limit: pinned to {m.get('backup_cpu_cores')} cores, every backup process within it: "
                f"{m.get('backup_cpu_limited')} {((facts.get('backup_cpu_affinity') or {}).get('processes'))}"]),
            f"  archiving: {m.get('archived_during_backup')} WAL files during the backup, new failures "
            f"{m.get('archive_failures_new')}, pg_wal at most x{m.get('pg_wal_ratio_max')} of max_wal_size  "
            f"server restarts {m.get('server_restarts')}",
            f"  back to normal after the backup: {m.get('rto_to_slo_s')} s  "
            f"left: sessions {m.get('backup_sessions_left')}, restore directory removed {m.get('restore_removed')}",
        ]
