"""NL-N-I06b: a full logical backup at peak -- an internal noisy neighbour whose shared resources
are the disk, the CPU and cleanup.

A full dump of the database runs on the target while the customers work (Framework NL-N-06 row,
docs/r5-internal-scenarios-plan.md 6.4). It reads every table through the memory cache, compresses
on the target's CPU, and holds ONE snapshot for its whole run, so the rows the customers update
cannot be cleaned until it ends. The customers must stay served, the dump must finish and read
back whole, and the database must clean up after it.

The fault is held until the dump ends (or its cap, fault.duration, passes: the dump is then ended
and the run fails); T1 is the moment it ended, so the return to normal is measured from there.
Cleanup is judged at the very start of validate, before validate's own long checks would hold it
back again. The ledger entry stays outstanding until the revert -- applied in validate after the
dump was read back, and again (finding nothing) in cleanup -- has ended every tagged session and
removed the dump directory.
"""

from __future__ import annotations

import asyncio
import statistics
import time
from dataclasses import asdict
from typing import Any, ClassVar

from resilience_tests.analysis import rto_decomposer
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults.base import HeldFault, PhaseAbort, register_fault
from resilience_tests.execution.workload import calibration, contract

HOLD_POLL_S = 2.0
END_AFTER_CAP_S = 60.0         # at the cap: how long the dump may take to exit once its sessions ended
VACUUM_POLL_S = 15.0           # per-table vacuum state, from the baseline on
CONFIRM_WINDOW_S = 60.0        # fault confirmed: disk reads over the dump's first minute
TYPE_MIN_SECONDS = 30          # per-type p99: seconds with data needed in each window
READ_BACK_TIMEOUT_S = 1800.0
# The tables the customers update (NEEDS SIGN-OFF, docs/r5-internal-scenarios-explained.md 5.5)
CUSTOMER_TABLES = ("stock", "customer", "district", "warehouse")
# "Back to normal" (Framework §6.2), watched from T1: the recovery phase must last until a return
# starting at the 60 s limit has been held for the whole sustain period.
RECOVERY_WATCH_SLACK_S = 10.0
VACUUM_AFTER_TIMEOUT_S = 600.0  # per table, the VACUUM right after the dump (vacuum_after)
P99_RATIO_MAX = 1.5            # the document's pass line (NEEDS SIGN-OFF); stated in the disclosures


def _short(table: str) -> str:
    return table.split(".")[-1]


def _is_tpcc(table: str) -> bool:
    return "." not in table or table.split(".")[0] == contract.TPCC_SCHEMA


class VacuumStateSampler:
    """The TPC-C tables' vacuum state every VACUUM_POLL_S (backup/vacuum_state events)."""

    def __init__(self, adapter: Any, stream: Any, interval_s: float = VACUUM_POLL_S) -> None:
        self.adapter, self.stream, self.interval_s = adapter, stream, interval_s
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="VacuumStateSampler")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _loop(self) -> None:
        while True:
            try:
                tables = [t for t in await self.adapter.table_vacuum_state() if _is_tpcc(t["table"])]
                self.stream.emit("backup", "vacuum_state", tables=tables)
            except Exception as exc:  # noqa: BLE001 -- a missed sample is recorded, never fatal
                self.stream.emit("backup", "vacuum_state_unavailable", error=f"{type(exc).__name__}: {exc}"[:300])
            await asyncio.sleep(self.interval_s)


class BackupAtPeakFault(HeldFault):
    """What every backup-at-peak run shares (NL-N-I06a physical, NL-N-I06b logical): the fault is held
    until the backup job ends or its cap passes (then its sessions are ended and the run fails), T1 is
    when it ended, back to normal is watched from there over 60 s windows, and the customers' impact
    during the job is measured the same way -- TPS lost, p99 of all transactions and of each type, disk
    reads in the job's first minute. A subclass says how its job is ended and what it reads once the
    job has ended."""

    job_word: ClassVar[str] = "backup"          # in milestones and messages
    exit_key: ClassVar[str] = "backup_exit_status"

    def __init__(self, ctx: Any) -> None:
        super().__init__(ctx)
        self._baseline_ns: list[int] = []      # [start, end] of the baseline window

    async def _end_job_sessions(self) -> int:
        """At the cap: end the job's sessions on the server; how many."""
        raise NotImplementedError

    async def _after_job_end(self) -> None:
        """Right after the job ended (T1 set): readings that must be taken at that moment."""

    def slo_tps_window_s(self) -> float | None:
        """Back to normal (Framework §6.2, "over 60 s") is judged over a whole window of the sustain
        period -- TPS and the p99 of every transaction in it, from the common workload's histograms --
        as NL-N-I03 does, not second by second: on 15 Dec 2026 the undisturbed baseline (p99 7.4 ms)
        never held a per-second bound of 11 ms for 60 s straight, so rto_to_slo_s could not be measured."""
        return rto_decomposer.SLO_SUSTAIN_S

    def _recovery_extension_s(self) -> float:
        """The recovery phase watches up to the plan's recovery_watch_s for a return to normal (it ends
        as soon as one is seen): a window starting that late still needs its whole 60 s to be seen.
        Was: just the 60 s limit, so on 15-16 Dec 2026 every run stopped watching after ~127 s with
        rto_to_slo_s not measured, and the real time back to normal was never known."""
        needed = self.plan.recovery_watch_s + rto_decomposer.SLO_SUSTAIN_S + RECOVERY_WATCH_SLACK_S
        return max(0.0, needed - self.ctx.phase_timeout_s("recovery"))

    def _data_growth(self) -> dict[str, Any]:
        """Reported: how much larger the data was when the job started than the size the calibration
        was loaded at -- the starting condition the scenario's lines hold for (max_data_growth_pct)."""
        loaded = (self.ctx.facts.get("calibration") or {}).get("loaded_bytes")
        at_job = (self.ctx.facts.get("injector_preflight") or {}).get("database_bytes")
        if not isinstance(loaded, (int, float)) or not loaded or not isinstance(at_job, (int, float)):
            self.ctx.not_measured["data_growth_at_dump_pct"] = "the loaded size or the size at the job's start is not known"
            return {"data_growth_at_dump_pct": NOT_MEASURED}
        self.ctx.facts["data_bytes_at_job"] = at_job
        return {"data_growth_at_dump_pct": round(100.0 * (at_job / loaded - 1.0), 2)}

    def _calibrated_p99(self) -> dict[str, Any]:
        """The customers' p99 during the job (exact, all types) against the calibration's high-normal
        p99 for windows of the baseline's length: the run's own 10-minute baseline p99 varies from run
        to run (7-12 ms on 15-18 Dec 2026, so the same 307 ms during the dump read as 26x or 42x), the
        approved calibration is one number for every run on it. Reported as oltp_p99_ms too."""
        ctx, name = self.ctx, "oltp_p99_calibrated_ratio"
        held = getattr(self._held, "p99_ms", None)
        cal = ctx.facts.get("calibration") or {}
        window_s = float(ctx.scenario.steady_state.duration_s)
        normal = calibration.normal_for(cal, window_s) if cal else None
        high = (normal or {}).get("high_normal_p99_ms")
        out: dict[str, Any] = {"oltp_p99_ms": round(float(held), 3)} if isinstance(held, (int, float)) else {}
        if not isinstance(held, (int, float)) or not isinstance(high, (int, float)) or high <= 0:
            ctx.not_measured[name] = ("the p99 during the job was not measured" if not isinstance(held, (int, float))
                                      else f"no calibration high-normal p99 for {window_s:g} s windows")
            return out | {name: NOT_MEASURED}
        ctx.facts["p99_against_calibration"] = {"job_p99_ms": round(float(held), 3), "high_normal_p99_ms": high,
                                                "window_s": window_s, "calibration_id": cal.get("id")}
        return out | {name: round(float(held) / float(high), 3)}

    async def baseline_started(self) -> None:
        self._baseline_ns = [time.monotonic_ns()]

    async def baseline_ended(self) -> None:
        if self._baseline_ns:
            self._baseline_ns.append(time.monotonic_ns())

    async def hold_and_release(self) -> dict[str, Any]:
        ctx = self.ctx
        cap_s = self._hold_s()
        assert cap_s is not None     # before_inject refused otherwise
        window: dict[str, Any] = {"cap_s": cap_s, "start_wall_s": time.time(), "start_mono_ns": time.monotonic_ns()}
        ctx.facts["hold"] = window
        ctx.emit("hold_start", planned_s=cap_s)
        ctx.open_load_window()
        deadline = time.monotonic() + cap_s
        progress = await ctx.fault_progress()
        while progress.get("running") and time.monotonic() < deadline:
            await asyncio.sleep(min(HOLD_POLL_S, max(0.0, deadline - time.monotonic())))
            progress = await ctx.fault_progress()
        capped = bool(progress.get("running"))
        if capped:
            # the cap passed: the job is ended (the run fails on its "finished" line)
            ctx.facts["backup_capped"] = {"ended_sessions": await self._end_job_sessions()}
            end_by = time.monotonic() + END_AFTER_CAP_S
            while progress.get("running") and time.monotonic() < end_by:
                await asyncio.sleep(HOLD_POLL_S)
                progress = await ctx.fault_progress()
        held = ctx.close_load_window()
        window.update(end_wall_s=time.time(), end_mono_ns=time.monotonic_ns(), load=asdict(held))
        self._held = held
        ctx.emit("hold_end", tps=held.tps, p99_ms=held.p99_ms)
        ended = progress.get("ended_mono_ns")
        t1 = ended if isinstance(ended, int) else time.monotonic_ns()
        ctx.set_t1(t1)
        ctx.milestone(f"{self.job_word} ended: exit {progress.get('exit_status')}" + (" (cap reached)" if capped else ""),
                      at_mono_ns=t1)
        ctx.emit("t1", t1_mono_ns=t1, action=f"{self.job_word} ended", exit_status=progress.get("exit_status"))
        ctx.facts["backup_job"] = {k: v for k, v in progress.items() if k != "command"} | {"capped": capped}
        await self._after_job_end()
        self._released = {"held_s": round((window["end_mono_ns"] - window["start_mono_ns"]) / 1e9, 3),
                          self.exit_key: progress.get("exit_status"), "capped": capped}
        return self._released

    def _customer_tps_lost(self, m: dict[str, Any]) -> dict[str, Any]:
        ratio = m.get("oltp_tps_ratio")
        if isinstance(ratio, (int, float)):
            return {"customer_tps_lost_pct": round(100.0 * (1.0 - ratio), 2)}
        self.ctx.not_measured["customer_tps_lost_pct"] = self.ctx.not_measured.get("oltp_tps_ratio", "no TPS ratio")
        return {"customer_tps_lost_pct": NOT_MEASURED}

    def _job_finished(self) -> tuple[bool, dict[str, Any]]:
        job = self.ctx.facts.get("backup_job") or {}
        return job.get("exit_status") == 0 and not job.get("capped"), job

    def _disk_read_ratio(self, events: list[Any]) -> dict[str, Any]:
        ctx, name = self.ctx, "disk_read_ratio"
        t0 = ctx.t0_ns
        if t0 is None or len(self._baseline_ns) < 2:
            ctx.not_measured[name] = "no baseline window or no T0"
            return {name: NOT_MEASURED}

        def mean_bi(lo: int, hi: int) -> float | None:
            vals = [float(e.data["bi"]) for e in events if e.source == "host_stats" and e.kind == "sample"
                    and lo <= e.t_mono_ns <= hi and e.data.get("bi") is not None]
            return statistics.fmean(vals) if vals else None
        base = mean_bi(self._baseline_ns[0], self._baseline_ns[1])
        first = mean_bi(t0, t0 + int(CONFIRM_WINDOW_S * 1e9))
        if base is None or first is None:
            ctx.not_measured[name] = "the target's disk reads (vmstat) were not sampled in the baseline or the job's first minute"
            return {name: NOT_MEASURED}
        ctx.facts["disk_reads_kib_s"] = {"baseline_mean": round(base, 1), "dump_first_minute_mean": round(first, 1)}
        return {name: round(first / max(base, 1.0), 2)}

    def _type_p99(self, events: list[Any]) -> dict[str, Any]:
        """Per type: the median of the per-second p99 during the job over the same in the baseline."""
        ctx, name = self.ctx, "customer_type_p99_ratio_max"
        t0, t1 = ctx.t0_ns, ctx.t1_ns
        if t0 is None or t1 is None or len(self._baseline_ns) < 2:
            ctx.not_measured[name] = "no baseline window, or the job's window is not known"
            return {name: NOT_MEASURED}

        def medians(lo: int, hi: int) -> dict[str, float]:
            per: dict[str, list[float]] = {}
            for e in events:
                if e.kind != contract.SAMPLE_KIND or e.source != contract.SAMPLE_SOURCE or not lo <= e.t_mono_ns <= hi:
                    continue
                for t, stats in (e.data.get(contract.BY_TYPE) or {}).items():
                    if stats.get("p99_ms") is not None:
                        per.setdefault(t, []).append(float(stats["p99_ms"]))
            return {t: statistics.median(v) for t, v in per.items() if len(v) >= TYPE_MIN_SECONDS}
        base, during = medians(self._baseline_ns[0], self._baseline_ns[1]), medians(t0, t1)
        types = sorted(set(base) & set(during))
        missing = sorted(set(contract.TPCC_TYPES) - set(types))
        if not types or missing:
            ctx.not_measured[name] = (f"fewer than {TYPE_MIN_SECONDS} seconds with a p99 for "
                                      f"{', '.join(missing) or 'every type'} in the baseline or during the job")
            return {name: NOT_MEASURED}
        ratios = {t: round(during[t] / base[t], 3) for t in types if base[t] > 0}
        ctx.facts["customer_type_p99_ms"] = {t: {"baseline_median": round(base[t], 2), "dump_median": round(during[t], 2),
                                                 "ratio": ratios.get(t)} for t in types}
        if len(ratios) != len(types):
            ctx.not_measured[name] = "a type's baseline p99 is 0"
            return {name: NOT_MEASURED}
        return {name: max(ratios.values())}


@register_fault
class LogicalBackupFault(BackupAtPeakFault):
    fault_type = "logical_backup"
    fact_key = "logical_backup"
    job_word = "dump"
    exit_key = "dump_exit_status"

    def __init__(self, ctx: Any) -> None:
        super().__init__(ctx)
        self._at_dump_end: list[dict[str, Any]] | None = None

    @property
    def plan(self) -> Any:
        return self.ctx.scenario.fault.logical_backup

    async def _end_job_sessions(self) -> int:
        return await self.ctx.adapter.end_backup_sessions()

    async def _after_job_end(self) -> None:
        try:
            self._at_dump_end = [t for t in await self.ctx.adapter.table_vacuum_state() if _is_tpcc(t["table"])]
        except Exception as exc:  # noqa: BLE001 -- the cleanup check then reads its start from the samples
            self.ctx.facts["vacuum_at_dump_end_error"] = f"{type(exc).__name__}: {exc}"[:300]
        if self.plan.vacuum_after:
            await self._vacuum_after()

    async def _vacuum_after(self) -> None:
        """The cleanup a DBA does after a backup (vacuum_after): each named table VACUUMed at once, in
        turn; its time counts in back to normal (measured from the dump's end). Dead rows before (at the
        dump's end) and after are recorded, so the run shows it worked."""
        ctx = self.ctx
        tables = [contract.TPCC_TABLES[t] for t in self.plan.vacuum_after]
        started = time.monotonic()
        result: dict[str, Any] = {"tables": [], "total_s": None, "done": False}
        ctx.facts["vacuum_after_dump"] = result
        try:
            done = await ctx.adapter.vacuum_tables(tables, VACUUM_AFTER_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001 -- recorded; the run then fails on vacuum_after_done
            result["error"] = f"{type(exc).__name__}: {exc}"[:300]
            done = []
        result["total_s"] = round(time.monotonic() - started, 3)
        before = {t["table"]: t["dead"] for t in (self._at_dump_end or [])}
        try:
            after = {t["table"]: t["dead"] for t in await ctx.adapter.table_vacuum_state()}
        except Exception as exc:  # noqa: BLE001 -- the dead rows after are then unknown, not assumed
            result["after_error"] = f"{type(exc).__name__}: {exc}"[:300]
            after = {}
        result["tables"] = [d | {"dead_before": before.get(d["table"]), "dead_after": after.get(d["table"])} for d in done]
        result["done"] = len(done) == len(tables) and all(d.get("ok") for d in done)
        ctx.milestone(f"VACUUM after the dump: {', '.join(self.plan.vacuum_after)} in {result['total_s']} s"
                      + ("" if result["done"] else " (NOT all done)"))
        ctx.emit("vacuum_after_dump", **result)

    async def observe_settings(self) -> dict[str, str]:
        # the settings the cleanup after the dump depends on: read only, compared after the run
        return await self.ctx.adapter.observe_autovacuum_settings()

    async def check_ready(self) -> None:
        unknown = sorted(set(self.plan.vacuum_after) - set(contract.TPCC_TABLES))
        if unknown:
            raise PhaseAbort(f"vacuum_after names tables the workload does not have: {unknown}")
        if not self.ctx.node.backup_dir:
            raise PhaseAbort(f"{self.ctx.node.name} has no backup_dir (infrastructure feature backup_scratch_dir)")
        try:      # before the baseline: a target without the dump programs is refused in seconds
            tools = await self.ctx.adapter.resolve_backup_tools()
        except RuntimeError as exc:
            raise PhaseAbort(str(exc)) from None
        self.ctx.facts["backup_tools"] = list(tools)

    def phase_extension_s(self, phase: str) -> float:
        if phase == "validate":
            return self.plan.cleanup_wait_s + READ_BACK_TIMEOUT_S
        if phase == "recovery":
            return self._recovery_extension_s()
        return super().phase_extension_s(phase)

    def samplers(self) -> list[Any]:
        return [VacuumStateSampler(self.ctx.adapter, self.ctx.stream)]

    async def after_inject(self, detail: dict[str, Any]) -> None:
        ctx = self.ctx
        ctx.disclosures.append(
            f"The dump ({detail.get('jobs')} parallel jobs, directory format) is written to the target's own disk "
            f"({detail.get('dump_dir')}), which the database also uses: harsher than a backup to separate storage.")
        ctx.disclosures.append(
            f"Customers' p99: all types together from the exact window percentile; per type, the median of the "
            f"per-second p99 during the dump against the same in the baseline (the samples hold no per-type "
            f"histograms). Both must stay at most {P99_RATIO_MAX:g}x (NEEDS SIGN-OFF).")
        if self.plan.vacuum_after:
            ctx.disclosures.append(
                f"Backup plus cleanup: right after the dump ends the run VACUUMs {', '.join(self.plan.vacuum_after)} "
                "itself (the cleanup a DBA does after a backup); back to normal is measured from the dump's end, "
                "so it includes the VACUUM's time. The database is not left to its autovacuum alone.")
        ctx.disclosures.append(
            f"Cleanup after the dump is judged at the start of validate, before its own checks: within "
            f"{self.plan.cleanup_wait_s:g} s, every customer-updated table that went past its autovacuum trigger "
            "during the dump has been vacuumed since, and its dead rows are back to at most the larger of its "
            "trigger and its own peak in the baseline (NEEDS SIGN-OFF).")

    # --- the dump's effect on cleanup ---------------------------------------------------------

    def _vacuum_samples(self, events: list[Any], since: int | None, until: int | None) -> list[Any]:
        return [e for e in events if e.source == "backup" and e.kind == "vacuum_state"
                and (since is None or e.t_mono_ns >= since) and (until is None or e.t_mono_ns <= until)]

    def _crossed(self, events: list[Any]) -> dict[str, dict[str, Any]]:
        """Customer-updated tables whose dead rows went past their autovacuum trigger during the dump."""
        out: dict[str, dict[str, Any]] = {}
        samples = self._vacuum_samples(events, self.ctx.t0_ns, self.ctx.t1_ns)
        tail = [{"tables": self._at_dump_end}] if self._at_dump_end else []
        for data in [e.data for e in samples] + tail:
            for t in data.get("tables") or []:
                name = _short(t["table"])
                if name in CUSTOMER_TABLES and float(t["dead"]) > float(t["trigger"]):
                    peak = out.setdefault(name, {"dead_max": 0, "trigger": float(t["trigger"])})
                    peak["dead_max"] = max(peak["dead_max"], int(t["dead"]))
        return out

    def _baseline_peaks(self, events: list[Any]) -> dict[str, int]:
        if len(self._baseline_ns) < 2:
            return {}
        peaks: dict[str, int] = {}
        for e in self._vacuum_samples(events, self._baseline_ns[0], self._baseline_ns[1]):
            for t in e.data.get("tables") or []:
                peaks[_short(t["table"])] = max(peaks.get(_short(t["table"]), 0), int(t["dead"]))
        return peaks

    async def before_validate(self) -> None:
        """Cleanup after the dump, before validate's own checks hold it back again."""
        ctx = self.ctx
        events = ctx.events()
        crossed = self._crossed(events)
        peaks = self._baseline_peaks(events)
        result: dict[str, Any] = {"crossed": sorted(crossed), "baseline_peaks": peaks, "waited_s": 0.0}
        ctx.facts["cleanup_after_dump"] = result
        if not crossed:
            return
        at_end = {_short(t["table"]): t for t in (self._at_dump_end or [])}
        started = time.monotonic()
        deadline = started + self.plan.cleanup_wait_s
        while True:
            try:
                now = {_short(t["table"]): t for t in await ctx.adapter.table_vacuum_state() if _is_tpcc(t["table"])}
            except Exception as exc:  # noqa: BLE001 -- unreadable: retried until the deadline
                now, result["read_error"] = {}, f"{type(exc).__name__}: {exc}"[:300]
            per = {}
            for name in crossed:
                cur, end = now.get(name), at_end.get(name)
                if cur is None or end is None:
                    per[name] = {"cleaned": None}
                    continue
                vacuumed = (cur["autovacuum_count"] > end["autovacuum_count"] or cur["vacuum_count"] > end["vacuum_count"])
                limit = max(float(cur["trigger"]), float(peaks.get(name, 0)))
                per[name] = {"vacuumed": vacuumed, "dead": cur["dead"], "limit": round(limit),
                             "cleaned": vacuumed and float(cur["dead"]) <= limit}
            result["tables"] = per
            result["waited_s"] = round(time.monotonic() - started, 1)
            if all(p.get("cleaned") for p in per.values()) or time.monotonic() >= deadline:
                break
            await asyncio.sleep(VACUUM_POLL_S)
        result["cleaned"] = all(p.get("cleaned") is True for p in per.values())
        ctx.emit("cleanup_after_dump", **{k: v for k, v in result.items() if k != "baseline_peaks"})

    # --- measures -----------------------------------------------------------------------------

    async def measure(self, events: list[Any]) -> dict[str, Any]:
        ctx = self.ctx
        m = await super().measure(events)           # oltp_tps_ratio, oltp_p99_ratio over the dump
        m.update(self._customer_tps_lost(m))
        m.update(self._data_growth())
        m.update(self._type_p99(events))
        m.update(self._calibrated_p99())
        if self.plan.vacuum_after:
            m.update(self._vacuum_after_measures())
        disk = self._disk_read_ratio(events)
        m.update(disk)
        crossed = self._crossed(events)
        ctx.facts["tables_past_trigger_during_dump"] = crossed
        m["tables_past_trigger"] = len(crossed)
        m.update(self._confirmed(disk.get("disk_read_ratio"), crossed))
        m.update(self._cleanup())
        finished, job = self._job_finished()
        m["dump_finished"] = finished
        if isinstance(job.get("duration_s"), (int, float)):
            m["dump_duration_s"] = job["duration_s"]
        dump_dir = job.get("dump_dir")
        m.update(await self._dump_checks(dump_dir, finished))
        m.update(await self._leftovers())
        return m

    def _confirmed(self, disk_ratio: Any, crossed: dict[str, Any]) -> dict[str, Any]:
        """All three: tagged sessions seen (the driver), disk reads up, a table past its trigger."""
        ctx = self.ctx
        seen = (ctx.facts.get("fault_confirmation") or {}).get("sessions_seen")
        parts = {"sessions_seen": seen, "disk_read_ratio": disk_ratio,
                 "disk_read_ratio_min": self.plan.disk_read_ratio_min, "tables_past_trigger": sorted(crossed)}
        ctx.facts["fault_confirmed_parts"] = parts
        if not isinstance(seen, int) or not isinstance(disk_ratio, (int, float)):
            ctx.not_measured["fault_confirmed"] = "the dump's sessions or the disk reads were not measured"
            return {"fault_confirmed": NOT_MEASURED}
        ctx.not_measured.pop("fault_confirmed", None)
        return {"fault_confirmed": seen > 0 and disk_ratio >= self.plan.disk_read_ratio_min and bool(crossed)}

    def _vacuum_after_measures(self) -> dict[str, Any]:
        result = self.ctx.facts.get("vacuum_after_dump")
        if not result:
            # the dump never ended in this run (or the step never ran): not a pass by absence
            self.ctx.not_measured["vacuum_after_done"] = "the VACUUM after the dump did not run"
            return {"vacuum_after_done": NOT_MEASURED}
        return {"vacuum_after_done": bool(result.get("done")), "vacuum_after_s": result.get("total_s")}

    def _cleanup(self) -> dict[str, Any]:
        result = self.ctx.facts.get("cleanup_after_dump")
        name = "dead_rows_cleaned"
        if not result:
            self.ctx.not_measured[name] = "the cleanup after the dump was not observed"
            return {name: NOT_MEASURED}
        if not result.get("crossed"):
            # no table went past its trigger: nothing to clean, so this is never a pass by absence
            self.ctx.not_measured[name] = "no customer-updated table went past its autovacuum trigger during the dump"
            return {name: NOT_MEASURED}
        return {name: bool(result.get("cleaned"))}

    async def _dump_checks(self, dump_dir: str | None, finished: bool) -> dict[str, Any]:
        """The dump's size, and whether it reads back whole with every TPC-C table's data in it."""
        ctx = self.ctx
        if not dump_dir:
            ctx.not_measured["dump_valid"] = "no dump directory is known"
            return {"dump_valid": NOT_MEASURED}
        if not finished:
            ctx.facts["dump_read_back"] = {"skipped": "the dump did not finish"}
            return {"dump_valid": False}
        try:
            read = await ctx.adapter.backup_read_back(dump_dir, READ_BACK_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001 -- not read back is not valid, never assumed valid
            ctx.not_measured["dump_valid"] = f"the dump could not be read back: {type(exc).__name__}: {exc}"[:300]
            return {"dump_valid": NOT_MEASURED}
        missing = sorted(set(contract.TPCC_TABLES.values()) - set(read.get("tables_with_data") or []))
        ctx.facts["dump_read_back"] = {**{k: v for k, v in read.items() if k != "tables_with_data"},
                                       "tables_with_data": len(read.get("tables_with_data") or []),
                                       "tpcc_tables_missing": missing}
        out: dict[str, Any] = {"dump_bytes": read["bytes"]} if isinstance(read.get("bytes"), int) else {}
        return out | {"dump_valid": read.get("listing_exit") == 0 and not missing and read.get("read_back_exit") == 0}

    async def _leftovers(self) -> dict[str, Any]:
        """The revert applied here, after the read-back (cleanup's revert then finds nothing), and
        what is left read back from the target."""
        ctx = self.ctx
        names = ("backup_sessions_left", "dump_dir_removed")
        try:
            _, revert = await ctx.revert_fault()
            ctx.facts["backup_revert"] = revert
            sessions = await ctx.adapter.backup_sessions()
        except Exception as exc:  # noqa: BLE001 -- recorded; both measures are then not measured
            for n in names:
                ctx.not_measured[n] = f"what the backup left could not be read: {type(exc).__name__}: {exc}"[:300]
            return {n: NOT_MEASURED for n in names}
        removed = revert.get("dump_dir_removed")
        out: dict[str, Any] = {"backup_sessions_left": len(sessions)}
        if isinstance(removed, bool):
            out["dump_dir_removed"] = removed
        else:
            out["dump_dir_removed"] = NOT_MEASURED
            ctx.not_measured["dump_dir_removed"] = revert.get("not_removed") or "the dump directory could not be read"
        return out

    @classmethod
    def summary_lines(cls, r: dict[str, Any]) -> list[str]:
        facts = r.get("facts") or {}
        job = facts.get("backup_job")
        if job is None:
            return []
        m = r.get("measured") or {}
        cleanup = facts.get("cleanup_after_dump") or {}
        read = facts.get("dump_read_back") or {}
        size = m.get("dump_bytes")
        vac = facts.get("vacuum_after_dump")
        extra = [] if vac is None else [
            f"  VACUUM after the dump: done {vac.get('done')} in {vac.get('total_s')} s  "
            + "  ".join(f"{_short(t['table'])} {t.get('dead_before')}->{t.get('dead_after')} dead ({t.get('seconds')} s)"
                        for t in vac.get("tables") or [])]
        return [
            "",
            f"full logical backup at peak ({(r.get('scenario') or {}).get('id') or 'logical_backup'}):",
            f"  dump: exit {job.get('exit_status')}{' (cap reached)' if job.get('capped') else ''}  "
            f"{m.get('dump_duration_s')} s  {round(size / 1e9, 2) if isinstance(size, int) else '?'} GB  "
            f"read back: exit {read.get('read_back_exit')}, TPC-C tables missing {read.get('tpcc_tables_missing')}",
            f"  data at the dump's start: {m.get('data_growth_at_dump_pct')}% above the loaded size",
            f"  customers: TPS lost {m.get('customer_tps_lost_pct')}%  p99 x{m.get('oltp_p99_ratio')} (all)  "
            f"worst type x{m.get('customer_type_p99_ratio_max')}  disk reads x{m.get('disk_read_ratio')}",
            f"  p99 during the dump: {m.get('oltp_p99_ms')} ms = x{m.get('oltp_p99_calibrated_ratio')} the "
            "calibration's high-normal p99",
            *extra,
            f"  past the autovacuum trigger during the dump: {cleanup.get('crossed')}  cleaned within "
            f"{cleanup.get('waited_s')} s: {cleanup.get('cleaned')}",
            f"  back to normal after the dump: {m.get('rto_to_slo_s')} s  "
            f"left: sessions {m.get('backup_sessions_left')}, dump directory removed {m.get('dump_dir_removed')}",
        ]
