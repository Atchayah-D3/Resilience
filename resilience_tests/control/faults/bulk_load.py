"""NL-N-I05a: a big data import -- an internal noisy neighbour whose shared resources are the WAL, the
checkpointer and the disk. Source: docs/Resilience_Noisy_Neighbour_Scenario_Briefing.pdf, card I5;
spec 013.

Next to the customers (the common TPC-C workload), the environment's loader login imports the
harness's data file through ONE COPY into the indexed load table, as one transaction, from a process
of its own (fault.bulk_load). The harness ends the COPY (it commits) once wal_target_x_max_wal_size x
max_wal_size of WAL was written since it started, or at fault.duration; the loader ends it itself at the
row cap. The load window -- the COPY's start to its commit -- is measured like every held fault's hold,
and T1 is the commit. Then:

  the storm      the COPY committed rows and the server's requested-checkpoint counter rose by
                 forced_checkpoints_min or more (fault_confirmed, from the load's own record); the WAL
                 rate in the load's first minute is wal_rate_ratio_min x the baseline's; as many
                 checkpoints forced by WAL appear in the server log
  the customers  TPS ratio and p99 ratio over the load window (as every held fault), and TPC-C's
                 response-time limits on the worst one-second p90 of each type in it
  checkpoints    every one started from the load's start to the end of the recovery watch completed
                 (server log), none took longer than checkpoint_timeout; per checkpoint cycle the WAL
                 directory's peak, the checkpoint's duration and the customers' p99 (evidence)
  WAL directory  its peak (du every 10 s) against max_wal_size
  rows           rows in the table = rows sent (and = the COPY's own count)
  back to normal within checkpoint_timeout + BACK_TO_NORMAL_EXTRA_S of the commit
  data safety    the usual gates, the integrity check covering the load table and its two indexes
  nothing left   no loader session, no load table; settings and the loader login unchanged

NL-N-I05b (`mode: reload`, spec 014) uses the same behaviour on a plain staging table: round after round,
one transaction each -- TRUNCATE, COPY of one pass of the file, commit -- until fault.duration, the round in
progress then finishing within round_finish_cap_s or cancelled. It proves the storm by the WAL rate (first
minute and whole load against the baseline), reports forced checkpoints without judging them, judges every
round's rows and the table's final rows, records one evidence row per round, and watches recovery up to
RELOAD_RECOVERY_WATCH_S. NL-N-I05c (`batch_rows`) is 5a committed in batches, its control run.

Every threshold is NEEDS SIGN-OFF (I5 is not a Framework row) except data safety (Framework §16.3).

The run is INVALID (stopped, never a pass) when it could not be valid: the loader login is missing,
cannot log in (a test login at init) or is a superuser; max_wal_size or checkpoint_timeout cannot be read; the baseline missed
the planned rate; the data file is not the one the scenario names; there is no pilot, or one measured
with anything it depends on different (pilot version, harness host, server version, the file); the
disk guard fails (the load's worst case, the WAL directory's growth to 1.5 x max_wal_size and the
reserve do not fit, or would cross the standing disk abort) -- the login, file, pilot and disk guard are
checked at init, so such a run is refused in seconds, and all but the login again right before the load;
and, after the load, when the workload
driver's event loop ran DRIVER_LAG_MAX_S late during it, or the storm fell short (WAL rate, or forced
checkpoints of a committed COPY) while the loader's own process averaged LOADER_CPU_MAX_PCT of a core or
more (or was not measured): the harness, not the database, may have been the limit.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import re
import socket
import time
from pathlib import Path
from typing import Any

from resilience_tests.analysis import rto_decomposer
from resilience_tests.analysis.predicates import NOT_MEASURED
from resilience_tests.control.faults.base import HeldFault, PhaseAbort, Sampler, register_fault
from resilience_tests.control.faults.connection_leak import driver_figures
from resilience_tests.execution.injectors.bulk_load import (PILOT_FILE, as_int, pilot_figures, requested, run_row_cap,
                                                           table_kind, wal_target_bytes)
from resilience_tests.execution.workload import contract
from resilience_tests.execution.workload.histogram import hist_percentile, merge_histograms
from resilience_tests.execution.workload.load_file import data_paths, file_problem, read_json, read_meta
from resilience_tests.execution.workload.tpcc.capacity import RESPONSE_LIMIT_MS

SOURCE = "bulk_load"                  # event stream source of the progress and WAL directory samples
NORMAL_TPS_FRACTION = 0.95            # back to normal: as NL-N-I01/I02 (NEEDS SIGN-OFF, pending the lead)
RATE_KEPT_FRACTION = 0.95             # the baseline must have kept the planned rate
PROGRESS_INTERVAL_S = 1.0
PROGRESS_RETRY_S = 2.0
WAL_DIR_INTERVAL_S = 10.0
WAL_DIR_RETRY_S = 10.0
FINISH_TIMEOUT_S = 600.0              # the COPY's end and commit after the harness asked for it
BACK_TO_NORMAL_EXTRA_S = 60.0         # back to normal within checkpoint_timeout + this (NEEDS SIGN-OFF)
RECOVERY_WATCH_SLACK_S = 10.0
CHECKPOINT_WAIT_EXTRA_S = 60.0        # a checkpoint's completion is waited for up to checkpoint_timeout + this
CHECKPOINT_POLL_S = 2.0
WAL_DIR_GROWTH_X = 1.5                # the disk guard reserves the WAL directory's growth to this x max_wal_size
LOADER_CPU_MAX_PCT = 80.0             # a shortfall with the loader this busy is the harness's (NEEDS SIGN-OFF)
DRIVER_LAG_MAX_S = 0.1                # as 2c (NEEDS SIGN-OFF)
PILOT_VERSION = 1                     # what the pilot measures and how; a pilot of another version is refused
PILOT_SECONDS = 60.0
RELOAD_RECOVERY_WATCH_S = 900.0       # 5b: recovery is watched up to 15 minutes, so its time is always measured
RELOAD_FINISH_MARGIN_S = 60.0         # 5b: beyond the round finish cap, for the cancel and the end readings
ROUND_P99_EDGE_S = 5.0                # 5b: the customers' p99 is taken this long before and after a round's commit
WRITE_GAP_EDGE_S = 5.0
GB = 1024 ** 3


def n(value: Any) -> str:
    """A count with thousands separators, or the value as it is when it is not one."""
    return f"{value:,}" if isinstance(value, int) and not isinstance(value, bool) else str(value)


# --- pure helpers ----------------------------------------------------------------------------------

def wal_rate(samples: list[tuple[int, int]], start_ns: int, end_ns: int) -> float | None:
    """WAL bytes per second between the first and the last (time, WAL position) sample inside
    [start, end]; None with fewer than two or no time between them."""
    inside = sorted((t, b) for t, b in samples if start_ns <= t <= end_ns)
    if len(inside) < 2 or inside[-1][0] <= inside[0][0]:
        return None
    return (inside[-1][1] - inside[0][1]) / ((inside[-1][0] - inside[0][0]) / 1e9)


def checkpoint_records(entries: list[tuple[int, dict[str, Any]]]) -> list[dict[str, Any]]:
    """The server log's checkpoints from (time, parsed line) entries in order: each start paired with
    the next completion (there is one checkpointer). A completion with no start before it (a checkpoint
    already running when the entries begin) is left out; a start without a completion is kept, open."""
    out: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for t, e in entries:
        if e.get("event") == "start":
            if current is not None:
                out.append(current)
            flags = list(e.get("flags") or [])
            current = {"start_mono_ns": t, "flags": flags, "forced_by_wal": "wal" in flags, "complete_mono_ns": None}
        elif e.get("event") == "complete" and current is not None:
            current.update(complete_mono_ns=t, total_s=e.get("total_s"), write_s=e.get("write_s"),
                           sync_s=e.get("sync_s"), buffers=e.get("buffers"), distance_kb=e.get("distance_kb"))
            out.append(current)
            current = None
    if current is not None:
        out.append(current)
    return out


def worst_p90_ms(samples: list[dict[str, Any]]) -> dict[str, float]:
    """The worst one-second p90 of each transaction type in the samples (types that ran)."""
    worst: dict[str, float] = {}
    for s in samples:
        for t, stats in (s.get(contract.BY_TYPE) or {}).items():
            p90 = (stats or {}).get("p90_ms")
            if p90 is not None:
                worst[t] = max(worst.get(t, 0.0), float(p90))
    return worst


def window_p99_ms(samples: list[dict[str, Any]]) -> float | None:
    """p99 over the samples' merged latency histograms; without histograms, the worst one-second p99
    (an upper bound); None without samples."""
    if not samples:
        return None
    if all(s.get("latency_hist") is not None for s in samples):
        return hist_percentile(merge_histograms(s["latency_hist"] for s in samples), 0.99)
    values = [float(s["p99_ms"]) for s in samples if s.get("p99_ms") is not None]
    return max(values) if values else None


def value_at(samples: list[tuple[int, int]], t: int) -> int | None:
    """The last sampled value at or before `t` (samples in time order); None before the first."""
    best = None
    for ts, v in samples:
        if ts > t:
            break
        best = v
    return best


def checkpoint_cycles(records: list[dict[str, Any]], load_start: int, load_end: int,
                      wal_dir: list[tuple[int, int]], workload: list[tuple[int, dict[str, Any]]]) -> list[dict[str, Any]]:
    """One row per checkpoint forced by WAL during the load, from its start to the next one's (the last:
    to the commit): the WAL directory's peak, the checkpoint's duration and the customers' p99."""
    forced = [r for r in records if r["forced_by_wal"] and load_start <= r["start_mono_ns"] <= load_end]
    rows = []
    for i, r in enumerate(forced):
        start = r["start_mono_ns"]
        end = forced[i + 1]["start_mono_ns"] if i + 1 < len(forced) else load_end
        peak = max((b for t, b in wal_dir if start <= t <= end), default=None)
        p99 = window_p99_ms([d for t, d in workload if start < t <= end])
        rows.append({"cycle": i + 1, "start_s": round((start - load_start) / 1e9, 1),
                     "length_s": round((end - start) / 1e9, 1), "wal_dir_peak_bytes": peak,
                     "checkpoint_total_s": r.get("total_s"), "completed": r.get("complete_mono_ns") is not None,
                     "customers_p99_ms": None if p99 is None else round(p99, 2)})
    return rows


def disk_guard(space: dict[str, Any], wal_dir_bytes: int, max_wal_size_bytes: int, row_cap: int,
               disk_bytes_per_row: float, reserve_bytes: float, abort_pct: float | None) -> dict[str, Any]:
    """Whether the load's worst case fits on the data filesystem: {ok, why, ...figures}."""
    load_bytes = int(math.ceil(row_cap * disk_bytes_per_row))
    wal_growth = max(0, int(WAL_DIR_GROWTH_X * max_wal_size_bytes) - int(wal_dir_bytes))
    if not space.get("wal_same_filesystem", True):
        wal_growth = 0                     # the WAL directory grows on a filesystem of its own
    growth = load_bytes + wal_growth
    avail, used, size = int(space["avail_bytes"]), int(space["used_bytes"]), int(space["size_bytes"])
    free_after = avail - growth
    used_pct_after = round(100.0 * (used + growth + reserve_bytes) / size, 2) if size else None
    figures = {"avail_bytes": avail, "used_bytes": used, "size_bytes": size, "load_bytes_worst": load_bytes,
               "wal_dir_bytes": int(wal_dir_bytes), "wal_growth_bytes": wal_growth, "reserve_bytes": int(reserve_bytes),
               "free_after_bytes": free_after, "used_pct_after": used_pct_after, "standing_abort_pct": abort_pct,
               "row_cap": row_cap, "disk_bytes_per_row": disk_bytes_per_row,
               "wal_same_filesystem": space.get("wal_same_filesystem")}
    why = None
    if free_after < reserve_bytes:
        why = (f"the load's worst case ({row_cap:,} rows x {disk_bytes_per_row:g} bytes = {load_bytes / GB:.1f} GB) and "
               f"the WAL directory's growth to {WAL_DIR_GROWTH_X:g} x max_wal_size ({wal_growth / GB:.1f} GB) would "
               f"leave {free_after / GB:.1f} GB free on the data filesystem, less than the {reserve_bytes / GB:.0f} GB "
               "reserve")
    elif abort_pct is not None and used_pct_after is not None and used_pct_after >= abort_pct:
        why = (f"with the load's worst case, the WAL directory's growth and the reserve the data filesystem would "
               f"be {used_pct_after:g}% used, at or over the standing abort at {abort_pct:g}%")
    return {"ok": why is None, "why": why, **figures}


# --- samplers ----------------------------------------------------------------------------------------

class WalDirSampler:
    """The WAL directory's size every WAL_DIR_INTERVAL_S; one that cannot be read is recorded as
    unavailable, never as a number."""

    def __init__(self, adapter: Any, stream: Any) -> None:
        self.adapter, self.stream = adapter, stream
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="bulk-load-wal-dir")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while True:
            started = time.monotonic()
            try:
                size = await self.adapter.wal_directory_bytes()
                self.stream.emit(SOURCE, "wal_dir", bytes=int(size))
                await asyncio.sleep(max(0.0, WAL_DIR_INTERVAL_S - (time.monotonic() - started)))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 -- evidence; retried
                self.stream.emit(SOURCE, "wal_dir_unavailable", error=f"{type(exc).__name__}: {exc}"[:300])
                await asyncio.sleep(WAL_DIR_RETRY_S)


# --- the behaviour --------------------------------------------------------------------------------

@register_fault
class BulkLoadFault(HeldFault):
    fault_type = "bulk_load"
    fact_key = "bulk_load"

    def __init__(self, ctx: Any) -> None:
        super().__init__(ctx)
        self._observed: dict[str, Any] | None = None
        self._baseline_ns: dict[str, int] = {}
        self._pilot: dict[str, Any] | None = None
        self._run_cap: int | None = None
        self._watch_end_ns: int | None = None

    @property
    def plan(self) -> Any:
        plan = self.ctx.scenario.fault.bulk_load
        assert plan is not None      # the catalog requires it for bulk_load
        return plan

    @property
    def reload(self) -> bool:
        """5b (mode reload): rounds of TRUNCATE + COPY into the staging table, stopped on time."""
        return self.plan.mode == "reload"

    def _num(self, key: str) -> float | None:
        try:
            return float((self._observed or {}).get(key))      # type: ignore[arg-type]
        except (TypeError, ValueError):
            return None

    def max_wal_size_bytes(self) -> int | None:
        value = self._num("max_wal_size_bytes")
        return int(value) if value else None

    def checkpoint_timeout_s(self) -> float | None:
        return self._num("checkpoint_timeout_s")

    def back_to_normal_limit_s(self) -> float | None:
        timeout = self.checkpoint_timeout_s()
        return None if timeout is None else timeout + BACK_TO_NORMAL_EXTRA_S

    def run_root(self) -> Path:
        return self.ctx.run_dir.parent

    # --- init ------------------------------------------------------------------------------------

    async def observe_settings(self) -> dict[str, str]:
        """Read only, at init and again in validate (settings_unchanged: the server's WAL and checkpoint
        settings and the loader login); the first reading also refuses a target the test could not be
        valid on."""
        observed = await self.ctx.adapter.observe_load_settings()
        if self._observed is None:
            self._observed = dict(observed)
            self._check_target(observed)
        return {k: ("" if v is None else str(v)) for k, v in observed.items()}

    def _check_target(self, o: dict[str, Any]) -> None:
        login = o.get("loader_login")
        if o.get("role_exists") != "true" or o.get("role_can_login") != "true":
            raise PhaseAbort(f"invalid run: the loader login {login!r} does not exist on the target or cannot log in")
        if o.get("role_superuser") != "false":
            raise PhaseAbort(f"invalid run: the loader login {login!r} is a superuser (or its role could not be read): "
                             "an import login is not one, and a superuser would hide the limits a real one has")
        if not self.max_wal_size_bytes() or not self.checkpoint_timeout_s():
            raise PhaseAbort(f"invalid run: max_wal_size ({o.get('max_wal_size')!r}) or checkpoint_timeout "
                             f"({o.get('checkpoint_timeout')!r}) could not be read: the load's size and the rules "
                             "depend on them")
        if o.get("log_checkpoints") != "on":
            self.ctx.facts["log_checkpoints_off"] = (
                f"log_checkpoints is {o.get('log_checkpoints')!r} on the target: the server log has no checkpoint "
                "lines, so the checkpoints' completion and duration cannot be measured (the rules on them fail); "
                "recorded as a finding")

    def slo_tps_fraction(self) -> float | None:
        return NORMAL_TPS_FRACTION

    def slo_tps_window_s(self) -> float | None:
        return rto_decomposer.SLO_SUSTAIN_S

    def phase_extension_s(self, phase: str) -> float:
        if phase == "fault_inject":
            finish = self.plan.round_finish_cap_s + RELOAD_FINISH_MARGIN_S if self.reload else FINISH_TIMEOUT_S
            return (self._hold_s() or 0.0) + finish
        if phase == "recovery":
            limit = self.back_to_normal_limit_s()
            if limit is None:
                return 0.0
            needed = limit + rto_decomposer.SLO_SUSTAIN_S + RECOVERY_WATCH_SLACK_S
            if self.reload:
                needed = max(needed, RELOAD_RECOVERY_WATCH_S)
            return max(0.0, needed - self.ctx.phase_timeout_s("recovery"))
        return 0.0

    # --- baseline and the load -------------------------------------------------------------------

    def samplers(self) -> list[Sampler]:
        return [WalDirSampler(self.ctx.adapter, self.ctx.stream)]

    async def baseline_started(self) -> None:
        self._baseline_ns["start"] = time.monotonic_ns()

    async def baseline_ended(self) -> None:
        self._baseline_ns["end"] = time.monotonic_ns()

    def planned_rate(self) -> float | None:
        attached = self.ctx.attached_rate_tps
        if attached:
            return float(attached)
        prepared = (self.ctx.facts.get("workload_prepare") or {}).get("tpcc_data") or {}
        rate = (prepared.get("rate") or {}).get("rate_tps")
        return float(rate) if rate else self.ctx.scenario.workload.rate_tps

    def pilot_identity(self) -> dict[str, Any]:
        meta = read_meta(self.run_root()) or {}
        return {"pilot_version": PILOT_VERSION, "harness_host": socket.gethostname(),
                "server_version": (self._observed or {}).get("server_version"),
                "file_rows": meta.get("rows"), "file_seed": meta.get("seed")}

    async def before_inject(self) -> None:
        """The validity rules that need the baseline, checked before anything is applied."""
        await super().before_inject()
        ctx = self.ctx
        rate, baseline = self.planned_rate(), ctx.baseline
        if not rate:
            raise PhaseAbort("invalid run: the customers' planned rate is not known, so the baseline cannot be "
                             "checked against it")
        if baseline is not None and baseline.tps < RATE_KEPT_FRACTION * rate:
            raise PhaseAbort(f"invalid run: the baseline delivered {baseline.tps:.1f} TPS, below "
                             f"{RATE_KEPT_FRACTION:.0%} of the planned {rate:g} TPS")
        await self._check_load_ready("before the load")
        driver_cap = (ctx.facts.get("injector_preflight") or {}).get("row_cap")
        if driver_cap is not None and int(driver_cap) != self._run_cap:
            raise PhaseAbort(f"invalid run: the loader's row cap ({driver_cap:,}, from the pilot read in pre_fault) is "
                             f"not the one the disk guard checked ({self._run_cap:,}): the pilot changed during the run")

    async def check_ready(self) -> None:
        """Init, before the warm-up and the baseline: what can be checked now is checked now, so a run
        that cannot work is refused in seconds instead of after the baseline -- the loader login really
        logs in (its password in ~/.pgpass, its pg_hba.conf line), the data file and the pilot are
        usable, and the load's worst case fits on the disk. The data file, pilot and disk guard are
        checked again right before the load (before_inject): the disk may fill during the baseline."""
        ctx = self.ctx
        try:
            login = await ctx.adapter.loader_login_check()
        except Exception as exc:  # noqa: BLE001 -- the login could not be tried: refused, with why
            login = {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:300]}
        ctx.facts["loader_login_check"] = login
        if not login.get("ok"):
            raise PhaseAbort(f"invalid run: the loader login {login.get('login')!r} could not log in "
                             f"({login.get('error') or 'logged in as ' + repr(login.get('user'))}); check its password "
                             "in ~/.pgpass on the harness host and its pg_hba.conf line on the target")
        await self._check_load_ready("at init")

    async def _check_load_ready(self, when: str) -> None:
        """The data file, the pilot (and that it still holds), the run's row cap and the disk guard.
        Refuses the run (PhaseAbort) with the reason; nothing is applied."""
        ctx, plan = self.ctx, self.plan
        command = "`python -m resilience_tests.control.load_pilot --env <profile>` (with no workload running)"
        problem = file_problem(self.run_root(), plan.file_rows)
        if problem:
            raise PhaseAbort(f"invalid run: {problem}; run {command} first")
        pilot_path = self.run_root() / PILOT_FILE
        pilot = pilot_figures(read_json(pilot_path).get(ctx.node.name) or {}, plan)
        if not pilot.get("wal_bytes_per_row") or not pilot.get("disk_bytes_per_row"):
            which = "the plain staging table's " if self.reload else ""
            raise PhaseAbort(f"invalid run: no bulk-load pilot of {which}figures for {ctx.node.name} in {pilot_path}; "
                             f"run {command} first")
        here = self.pilot_identity()
        changed = {k: {"pilot": pilot.get(k), "now": v} for k, v in here.items() if pilot.get(k) != v}
        if changed:
            ctx.facts["load_pilot_changed"] = changed
            raise PhaseAbort(f"invalid run: the bulk-load pilot for {ctx.node.name} in {pilot_path} was measured with "
                             "something it depends on different: "
                             + "; ".join(f"{k} {d['pilot']!r} then, {d['now']!r} now" for k, d in changed.items())
                             + f". Run {command} again")
        self._pilot = pilot
        ctx.facts["load_pilot"] = pilot
        max_wal = self.max_wal_size_bytes()
        assert max_wal is not None     # _check_target refused otherwise
        # reload: one pass of the file per round; the old table's files stay until the round commits and
        # the next checkpoint removes them, so the guard counts two tables' worth
        cap = plan.file_rows if self.reload else run_row_cap(plan, max_wal, float(pilot["wal_bytes_per_row"]))
        self._run_cap = cap
        try:
            space = await ctx.adapter.data_filesystem_space()
            wal_now = await ctx.adapter.wal_directory_bytes()
        except Exception as exc:  # noqa: BLE001 -- without the figures the guard cannot be shown to hold
            raise PhaseAbort(f"invalid run: the data filesystem's space or the WAL directory's size could not be read "
                             f"for the disk guard {when}: {type(exc).__name__}: {exc}") from None
        guard = disk_guard(space, wal_now, max_wal, 2 * cap if self.reload else cap, float(pilot["disk_bytes_per_row"]),
                           plan.disk_reserve_gb * GB, ctx.max_data_fs_used_pct)
        guard["when"] = when
        ctx.facts["load_guard" if when == "before the load" else "load_guard_init"] = guard
        if not guard["ok"]:
            raise PhaseAbort(f"invalid run: disk guard {when}: {guard['why']} (NEEDS SIGN-OFF)")

    async def hold_and_release(self) -> dict[str, Any]:
        """The load: polled every second until the WAL target, the time cap, or the loader's own end
        (row cap, passes, an error); then the COPY is ended and committed (T1)."""
        ctx, plan = self.ctx, self.plan
        hold_s = self._hold_s()
        assert hold_s is not None   # before_inject refused otherwise
        max_wal = self.max_wal_size_bytes()
        assert max_wal is not None
        target = None if self.reload else wal_target_bytes(plan, max_wal)
        window: dict[str, Any] = {"planned_s": hold_s, "wal_target_bytes": target, "start_wall_s": time.time(),
                                  "start_mono_ns": time.monotonic_ns()}
        ctx.facts["hold"] = window
        ctx.emit("hold_start", planned_s=hold_s, wal_target_bytes=target)
        ctx.open_load_window()
        deadline = (ctx.t0_ns or window["start_mono_ns"]) + int(hold_s * 1e9)
        reason, last = "time_cap", None
        while True:
            started = time.monotonic()
            try:
                last = await ctx.adapter.load_progress()
                ctx.stream.emit(SOURCE, "load_progress", **last)
            except Exception as exc:  # noqa: BLE001 -- evidence; the time cap still bounds the load
                ctx.stream.emit(SOURCE, "load_progress_unavailable", error=f"{type(exc).__name__}: {exc}"[:300])
                last = None
            if last is not None and last.get("phase") in ("committed", "failed", "aborted"):
                reason = last.get("ended_by") or last.get("phase")
                break
            if target is not None and last is not None and int(last.get("wal_bytes") or 0) >= target:
                reason = "wal_target"
                break
            if time.monotonic_ns() >= deadline:
                reason = "time_cap"
                break
            await asyncio.sleep(max(0.0, (PROGRESS_INTERVAL_S if last is not None else PROGRESS_RETRY_S)
                                    - (time.monotonic() - started)))
        # reload: no new round from here; the one in progress may finish within the cap, else it is cancelled
        finished = await ctx.adapter.finish_load(
            ended_by=reason, timeout_s=plan.round_finish_cap_s if self.reload else FINISH_TIMEOUT_S)
        end_ns = int(finished.get("committed_mono_ns") or time.monotonic_ns())
        held = ctx.close_load_window()
        window.update(end_wall_s=time.time(), end_mono_ns=end_ns, ended_by=finished.get("ended_by") or reason,
                      committed=bool(finished.get("committed")))
        self._held = held
        ctx.facts["load_finish"] = finished
        ctx.set_t1(end_ns)
        ctx.emit("hold_end", tps=held.tps, p99_ms=held.p99_ms, ended_by=window["ended_by"])
        ctx.emit("t1", t1_mono_ns=end_ns, action="the load committed" if finished.get("committed")
                 else "the load ended without a commit")
        self._released = {"held_s": round((end_ns - window["start_mono_ns"]) / 1e9, 3), "ended_by": window["ended_by"],
                          "committed": window["committed"]}
        return self._released

    async def after_inject(self, detail: dict[str, Any]) -> None:
        d, plan, o = self.ctx.disclosures, self.plan, self._observed or {}
        meta = read_meta(self.run_root()) or {}
        pilot, guard = self._pilot or {}, self.ctx.facts.get("load_guard") or {}
        max_wal = self.max_wal_size_bytes() or 0
        if self.reload:
            d.append(f"Import login: {detail.get('login')!r} (tag {detail.get('application_name')}), created by the "
                     "operator; its role was read, never written. The staging table resilience_load.order_staging is the "
                     "harness's own (the data file's columns, no key and no index, autovacuum off on it), made before the "
                     "load and dropped at cleanup; the login was given USAGE on its schema and INSERT and TRUNCATE on it, "
                     "nothing else. Each round's TRUNCATE locks the staging table only, which no customer uses.")
        else:
            d.append(f"Import login: {detail.get('login')!r} (tag {detail.get('application_name')}), created by the "
                     "operator; its role was read, never written. The load table resilience_load.order_import is the "
                     "harness's own (primary key on import_id, index on item_id, autovacuum off on it), made before the "
                     "load and dropped at cleanup; the login was given USAGE on its schema and INSERT on it, nothing else.")
        source = (f"Data: one file of {n(meta.get('rows'))} order-line rows ({(meta.get('bytes') or 0) / GB:.2f} GB, "
                  f"fixed seed {meta.get('seed')}) on the harness host, sent again and again from a process of its own ")
        if self.reload:
            d.append(source + "round after round: each round one transaction of TRUNCATE and one COPY of the whole file, "
                     f"committed at its end; rounds start back to back until {self.ctx.scenario.fault.duration:g} s, then "
                     f"the round in progress may finish within {plan.round_finish_cap_s:g} s or is cancelled and rolled "
                     "back (NEEDS SIGN-OFF). The storm is proved by the WAL rate (at least "
                     f"{plan.wal_rate_ratio_min:g}x the baseline's in the first minute and on average over the load); "
                     "forced checkpoints are reported, not judged (NEEDS SIGN-OFF). Recovery is watched up to "
                     f"{RELOAD_RECOVERY_WATCH_S / 60:g} minutes so its time is always measured.")
        elif plan.batch_rows:
            d.append(source + f"in COPYs of {n(plan.batch_rows)} rows, each committed when it ends (the control run: "
                     "the same import as NL-N-I05a without its one long transaction, so the database may clean dead rows "
                     "between the batches; NEEDS SIGN-OFF).")
        else:
            d.append(source + "within ONE COPY: one transaction, so every row is committed at the end and none before. "
                     "While it runs the database may not clean dead rows anywhere such an old transaction could still "
                     "need: that held-back cleanup in the TPC-C tables is part of what such an import does.")
        if not self.reload:
            d.append(f"The load ends at {plan.wal_target_x_max_wal_size:g} x max_wal_size ({o.get('max_wal_size')}) = "
                     f"{wal_target_bytes(plan, max_wal) / GB:.1f} GB of WAL since it started, at {n(detail.get('row_cap'))} "
                     f"rows (the catalog's {n(plan.row_cap)}, at most {plan.row_cap_margin:g} x the rows the pilot's "
                     f"{pilot.get('wal_bytes_per_row')} bytes of WAL per row says the target needs), or at "
                     f"{self.ctx.scenario.fault.duration:g} s (NEEDS SIGN-OFF).")
        d.append(f"Disk guard before the load: {guard.get('avail_bytes', 0) / GB:.1f} GB free; worst case "
                 f"{guard.get('load_bytes_worst', 0) / GB:.1f} GB for the "
                 + ("staging table, twice (the old files stay until the round commits and the next checkpoint)"
                    if self.reload else "table and its indexes") + f" (the pilot's "
                 f"{pilot.get('disk_bytes_per_row')} bytes per row), {guard.get('wal_growth_bytes', 0) / GB:.1f} GB for the "
                 f"WAL directory's growth to {WAL_DIR_GROWTH_X:g} x max_wal_size, {plan.disk_reserve_gb:g} GB kept free "
                 f"(NEEDS SIGN-OFF).")
        if guard.get("wal_same_filesystem", True):
            d.append("The WAL directory is on the data directory's filesystem (no dedicated WAL volume), shared with "
                     "the data files and, on this target, the OS.")
        d.append(f"The customers' response times are judged on TPC-C's limits (New-Order, Payment, Order-Status, "
                 f"Delivery {RESPONSE_LIMIT_MS[contract.NEW_ORDER] / 1000:g} s; Stock-Level "
                 f"{RESPONSE_LIMIT_MS[contract.STOCK_LEVEL] / 1000:g} s) on the worst one-second p90 of each type in "
                 "the load window: stricter than the window's 90%. Back to normal (rto_to_slo_s): TPS >= "
                 f"{NORMAL_TPS_FRACTION:.0%} of the baseline and p99 <= {rto_decomposer.SLO_P99_MULTIPLIER:g}x for "
                 f"{rto_decomposer.SLO_SUSTAIN_S:g} s straight, counted from the commit, within checkpoint_timeout + "
                 f"{BACK_TO_NORMAL_EXTRA_S:g} s. Every threshold of this scenario is NEEDS SIGN-OFF (not a Framework row).")

    def measure_client_impact(self, m: dict[str, Any]) -> None:
        # the end of the recovery watch: validate has begun; the checkpoints started up to here are judged
        self._watch_end_ns = time.monotonic_ns()

    async def before_integrity_check(self) -> None:
        try:
            self.ctx.facts["load_table_at_check"] = await self.ctx.adapter.load_table_relations(table_kind(self.plan))
        except Exception as exc:  # noqa: BLE001 -- recorded; load_table_checked is then not measured
            self.ctx.facts["load_table_at_check"] = {"error": f"{type(exc).__name__}: {exc}"[:300]}

    # --- validate --------------------------------------------------------------------------------

    def _not(self, name: str, why: str) -> dict[str, Any]:
        self.ctx.not_measured[name] = why
        return {name: NOT_MEASURED}

    def _load_bounds(self) -> tuple[int, int] | None:
        hold = self.ctx.facts.get("hold") or {}
        start, end = hold.get("start_mono_ns"), hold.get("end_mono_ns")
        return (int(start), int(end)) if start and end else None

    async def measure(self, events: list[Any]) -> dict[str, Any]:
        ctx = self.ctx
        m: dict[str, Any] = dict(await super().measure(events))      # oltp_tps_ratio, oltp_p99_ratio over the load
        try:
            state = await ctx.adapter.load_state()
        except Exception as exc:  # noqa: BLE001 -- recorded; what needs it is not measured
            state = {"started": False, "error": f"{type(exc).__name__}: {exc}"}
        ctx.facts["bulk_load_state"] = {k: v for k, v in state.items() if k != "load"}
        m.update(self._server_limits())
        m.update(self._wal_rate(events))
        m.update(self._counter(state))
        m.update(await self._checkpoints())
        ctx.facts["load_cycles"] = self.cycles()
        m.update(self._wal_dir(events))
        m.update(self._response_time(events))
        m.update(self._loader(state))
        m.update(self._held_back(events))
        if self.reload:
            ctx.facts["load_rounds"] = self._round_evidence(state, events)
        m.update(await self._rows(state))
        m.update(self._table_checked())
        m.update(self._crash_restarts(ctx.events()))
        m.update(self._writer_gap(events))
        m.update(await self._leftovers())
        return m

    def _server_limits(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for name, value in (("checkpoint_timeout_s", self.checkpoint_timeout_s()),
                            ("max_wal_size_bytes", self.max_wal_size_bytes()),
                            ("back_to_normal_limit_s", self.back_to_normal_limit_s())):
            out.update({name: value} if value is not None else self._not(name, "not read from the server at init"))
        return out

    def _lsn_samples(self, events: list[Any]) -> list[tuple[int, int]]:
        return [(e.t_mono_ns, int(e.data["wal_lsn_bytes"])) for e in events
                if e.source == "db_activity" and e.kind == "sample" and e.data.get("wal_lsn_bytes") is not None]

    def _wal_rate(self, events: list[Any]) -> dict[str, Any]:
        plan, bounds = self.plan, self._load_bounds()
        samples = self._lsn_samples(events)
        out: dict[str, Any] = {}
        base = (wal_rate(samples, self._baseline_ns["start"], self._baseline_ns["end"])
                if {"start", "end"} <= set(self._baseline_ns) else None)
        first = whole = None
        if bounds is not None:
            first = wal_rate(samples, bounds[0], min(bounds[1], bounds[0] + int(plan.first_minute_s * 1e9)))
            whole = wal_rate(samples, bounds[0], bounds[1])
        self.ctx.facts["load_wal_rates_mb_s"] = {k: None if v is None else round(v / 1e6, 3)
                                                 for k, v in (("baseline", base), ("first_minute", first), ("whole", whole))}
        if base is not None:
            out["baseline_wal_mb_s"] = round(base / 1e6, 3)
        else:
            out.update(self._not("baseline_wal_mb_s", "fewer than two WAL samples in the baseline"))
        out.update({"load_wal_mb_s": round(whole / 1e6, 3)} if whole is not None
                   else self._not("load_wal_mb_s", "fewer than two WAL samples in the load window"))
        if base and first is not None:
            ratio = first / base
            out["load_wal_rate_ratio"] = round(ratio, 3)
            out["load_wal_rate_ok"] = ratio >= plan.wal_rate_ratio_min
        else:
            why = ("the baseline wrote no WAL" if base == 0 else
                   "the WAL rate in the baseline or the load's first minute was not measured")
            out.update(self._not("load_wal_rate_ratio", why))
            out.update(self._not("load_wal_rate_ok", why))
        if self.reload:
            # 5b: a steady storm -- the whole load's average WAL rate, too
            if base and whole is not None:
                out["load_wal_rate_ratio_whole"] = round(whole / base, 3)
                out["load_wal_rate_sustained_ok"] = whole / base >= plan.wal_rate_ratio_min
            else:
                why = "the WAL rate in the baseline or over the whole load was not measured"
                out.update(self._not("load_wal_rate_ratio_whole", why))
                out.update(self._not("load_wal_rate_sustained_ok", why))
        return out

    def _counter(self, state: dict[str, Any]) -> dict[str, Any]:
        before, after = requested(state.get("checkpoints_start")), requested(state.get("checkpoints_end"))
        if before is None or after is None:
            return self._not("forced_checkpoints_counter", "the checkpointer's counters were not read at the COPY's "
                                                           "start and commit")
        start, end = state.get("wal_lsn_start"), state.get("wal_lsn_end")
        out: dict[str, Any] = {"forced_checkpoints_counter": after - before}
        if start is not None and end is not None:
            out["load_wal_bytes"] = int(end) - int(start)
        return out

    def _checkpoint_entries(self, events: list[Any], since_ns: int) -> list[tuple[int, dict[str, Any]]]:
        out = []
        for e in events:
            if e.kind != "log_line" or e.t_mono_ns < since_ns:
                continue
            parsed = self.ctx.adapter.checkpoint_log_entry(e.data.get("line", ""))
            if parsed:
                out.append((e.t_mono_ns, parsed))
        return out

    async def _checkpoints(self) -> dict[str, Any]:
        """The server log's checkpoints from the load's start to the end of the recovery watch: waited
        for (bounded) until each has completed."""
        names = ("forced_checkpoints_logged", "forced_checkpoints_ok", "checkpoints_incomplete",
                 "checkpoint_over_timeout", "checkpoint_max_s")
        bounds, timeout = self._load_bounds(), self.checkpoint_timeout_s()
        if bounds is None or timeout is None:
            return {k: v for n in names for k, v in self._not(n, "the load window or checkpoint_timeout was not "
                                                                  "recorded").items()}
        if self.ctx.facts.get("log_checkpoints_off"):
            return {k: v for n in names for k, v in self._not(n, self.ctx.facts["log_checkpoints_off"]).items()}
        watch_end = self._watch_end_ns or time.monotonic_ns()
        records = self._judged(bounds[0], watch_end)
        open_ = [r for r in records if r["complete_mono_ns"] is None]
        if open_:
            deadline = max(r["start_mono_ns"] for r in open_) + int((timeout + CHECKPOINT_WAIT_EXTRA_S) * 1e9)
            while open_ and time.monotonic_ns() < deadline:
                await asyncio.sleep(CHECKPOINT_POLL_S)
                records = self._judged(bounds[0], watch_end)
                open_ = [r for r in records if r["complete_mono_ns"] is None]
        events = self.ctx.events()
        if not any(e.kind == "log_line" for e in events if e.t_mono_ns >= bounds[0]):
            return {k: v for n in names for k, v in self._not(n, "no line of the server log reached the harness "
                                                                  "during the load").items()}
        too_often = [p for _, p in self._checkpoint_entries(events, bounds[0]) if p.get("event") == "too_often"]
        forced = [r for r in records if r["forced_by_wal"] and r["start_mono_ns"] <= bounds[1]]
        done = [r for r in records if r["complete_mono_ns"] is not None and r.get("total_s") is not None]
        self.ctx.facts["load_checkpoints"] = [
            {"start_s": round((r["start_mono_ns"] - bounds[0]) / 1e9, 1), "flags": r["flags"],
             "completed": r["complete_mono_ns"] is not None, "total_s": r.get("total_s"), "write_s": r.get("write_s"),
             "sync_s": r.get("sync_s"), "buffers": r.get("buffers"), "distance_kb": r.get("distance_kb")}
            for r in records]
        if too_often:
            self.ctx.facts["checkpoints_too_often"] = {"lines": len(too_often),
                                                       "closest_s": min(p["apart_s"] for p in too_often)}
        out: dict[str, Any] = {"forced_checkpoints_logged": len(forced),
                               "forced_checkpoints_ok": len(forced) >= self.plan.forced_checkpoints_min,
                               "checkpoints_incomplete": len(open_),
                               "checkpoint_over_timeout": sum(1 for r in done if float(r["total_s"]) > timeout)}
        out.update({"checkpoint_max_s": max(float(r["total_s"]) for r in done)} if done
                   else self._not("checkpoint_max_s", "no checkpoint started and completed in the watch"))
        return out

    def _judged(self, start_ns: int, watch_end_ns: int) -> list[dict[str, Any]]:
        records = checkpoint_records(self._checkpoint_entries(self.ctx.events(), start_ns))
        return [r for r in records if r["start_mono_ns"] <= watch_end_ns]

    def _wal_dir_samples(self, events: list[Any]) -> list[tuple[int, int]]:
        return [(e.t_mono_ns, int(e.data["bytes"])) for e in events if e.source == SOURCE and e.kind == "wal_dir"]

    def _wal_dir(self, events: list[Any]) -> dict[str, Any]:
        bounds, max_wal = self._load_bounds(), self.max_wal_size_bytes()
        names = ("wal_dir_peak_bytes", "wal_dir_peak_ratio")
        if bounds is None or not max_wal:
            return {k: v for n in names for k, v in self._not(n, "the load window or max_wal_size was not recorded").items()}
        end = self._watch_end_ns or time.monotonic_ns()
        inside = [b for t, b in self._wal_dir_samples(events) if bounds[0] <= t <= end]
        if not inside:
            errors = [e.data.get("error") for e in events if e.source == SOURCE and e.kind == "wal_dir_unavailable"]
            why = "the WAL directory's size was not read during the load and recovery" + (
                f" ({errors[-1]})" if errors else "")
            return {k: v for n in names for k, v in self._not(n, why).items()}
        peak = max(inside)
        return {"wal_dir_peak_bytes": peak, "wal_dir_peak_ratio": round(peak / max_wal, 4)}

    def _workload_samples(self, events: list[Any]) -> list[tuple[int, dict[str, Any]]]:
        return [(e.t_mono_ns, e.data) for e in events
                if e.source == contract.SAMPLE_SOURCE and e.kind == contract.SAMPLE_KIND]

    def _response_time(self, events: list[Any]) -> dict[str, Any]:
        name = "load_response_time_ok"
        bounds = self._load_bounds()
        if bounds is None:
            return self._not(name, "the load window was not recorded")
        inside = [d for t, d in self._workload_samples(events) if bounds[0] < t <= bounds[1]]
        worst = worst_p90_ms(inside)
        missing = [t for t in RESPONSE_LIMIT_MS if t not in worst]
        if missing:
            return self._not(name, f"no {', '.join(missing)} transaction finished during the load")
        over = {t: round(v, 1) for t, v in worst.items() if t in RESPONSE_LIMIT_MS and v > RESPONSE_LIMIT_MS[t]}
        self.ctx.facts["load_p90_max_ms"] = {t: round(worst[t], 1) for t in RESPONSE_LIMIT_MS}
        if over:
            self.ctx.facts["load_p90_over_limit"] = over
        return {name: not over}

    def _loader(self, state: dict[str, Any]) -> dict[str, Any]:
        mean = state.get("cpu_pct_mean")
        out = {"loader_cpu_pct_mean": mean} if mean is not None else self._not(
            "loader_cpu_pct_mean", "the loader's own CPU was not recorded")
        self.ctx.facts["loader_load"] = {"cpu_pct_mean": mean, "cpu_pct_max": state.get("cpu_pct_max"),
                                         "loop_lag_max_s": state.get("loop_lag_max_s"), "samples": len(state.get("load") or [])}
        return out

    def _held_back(self, events: list[Any]) -> dict[str, Any]:
        """Evidence: how far the dead rows rose during the load (the one long transaction holds back their
        cleanup everywhere), and the longest transaction seen."""
        bounds = self._load_bounds()
        samples = [(e.t_mono_ns, e.data) for e in events if e.source == "db_activity" and e.kind == "sample"]
        if bounds is None or not samples:
            return self._not("dead_tuples_held_back", "no activity sample around the load")
        before = [d for t, d in samples if t <= bounds[0] and d.get("dead_tuples") is not None]
        inside = [d for t, d in samples if bounds[0] <= t <= bounds[1] and d.get("dead_tuples") is not None]
        if not before or not inside:
            return self._not("dead_tuples_held_back", "no dead-row count before and during the load")
        start = int(before[-1]["dead_tuples"])
        peak = max(int(d["dead_tuples"]) for d in inside)
        self.ctx.facts["load_held_back"] = {
            "dead_tuples_at_start": start, "dead_tuples_peak": peak,
            "longest_transaction_s_max": max((float(d.get("longest_transaction_s") or 0) for d in inside), default=None)}
        return {"dead_tuples_held_back": max(0, peak - start)}

    async def _reload_rows(self, state: dict[str, Any]) -> dict[str, Any]:
        """5b: every committed round loaded the whole file (its COPY's own count and the rows sent), none
        failed, and the staging table holds exactly one file's rows -- the last committed round's."""
        plan, out = self.plan, {}
        rounds = list(state.get("rounds") or [])
        committed = [r for r in rounds if r.get("outcome") == "committed"]
        out["load_rounds"] = len(committed)
        out["load_rounds_failed"] = sum(1 for r in rounds if r.get("outcome") in ("failed", "aborted"))
        out["load_rounds_cancelled"] = sum(1 for r in rounds if r.get("outcome") == "cancelled")
        out["load_rounds_short"] = sum(1 for r in committed
                                       if r.get("rows_copied") != plan.file_rows or r.get("rows_sent") != plan.file_rows)
        if state.get("rows_sent") is not None:
            out["load_rows_sent"] = int(state["rows_sent"])
        bounds = self._load_bounds()
        if bounds is not None:
            out["load_duration_s"] = round((bounds[1] - bounds[0]) / 1e9, 1)
        try:
            in_table = await self.ctx.adapter.load_table_rows("staging")
        except Exception as exc:  # noqa: BLE001 -- recorded; the rows rule is then not measured
            out.update(self._not("load_rows_in_table", f"the staging table's rows could not be counted: "
                                                       f"{type(exc).__name__}: {exc}"[:300]))
            out.update(self._not("load_rows_difference", "the staging table's rows could not be counted"))
            return out
        expected = plan.file_rows if committed else 0
        out["load_rows_in_table"] = in_table
        out["load_rows_difference"] = abs(int(in_table) - expected)
        self.ctx.facts["load_rows"] = {"file_rows": plan.file_rows, "in_table": in_table, "expected": expected,
                                       "rounds_committed": len(committed)}
        return out

    def _round_evidence(self, state: dict[str, Any], events: list[Any]) -> list[dict[str, Any]]:
        """5b, one row per round: its length, TRUNCATE time, rows and rows/s, the WAL it wrote, the dead rows
        at its commit and the customers' p99 around its commit (old data files go at that point)."""
        bounds = self._load_bounds()
        origin = bounds[0] if bounds else 0
        lsn = self._lsn_samples(events)
        dead = [(e.t_mono_ns, int(e.data["dead_tuples"])) for e in events if e.source == "db_activity"
                and e.kind == "sample" and e.data.get("dead_tuples") is not None]
        workload = self._workload_samples(events)
        edge = int(ROUND_P99_EDGE_S * 1e9)
        out = []
        for r in state.get("rounds") or []:
            start, end = r.get("started_mono_ns"), r.get("committed_mono_ns")
            row: dict[str, Any] = {"round": r.get("round"), "outcome": r.get("outcome"), "truncate_s": r.get("truncate_s"),
                                   "rows": r.get("rows_copied") if r.get("rows_copied") is not None else r.get("rows_sent"),
                                   "start_s": None if start is None else round((start - origin) / 1e9, 1)}
            if start is not None and end is not None:
                length = (end - start) / 1e9
                w0, w1 = value_at(lsn, start), value_at(lsn, end)
                p99 = window_p99_ms([d for t, d in workload if end - edge < t <= end + edge])
                row.update(length_s=round(length, 1),
                           rows_per_s=round(row["rows"] / length) if row["rows"] and length > 0 else None,
                           wal_mb=None if w0 is None or w1 is None else round((w1 - w0) / 1e6, 1),
                           dead_rows_at_commit=value_at(dead, end),
                           customers_p99_ms_at_commit=None if p99 is None else round(p99, 1))
            out.append(row)
        return out

    async def _rows(self, state: dict[str, Any]) -> dict[str, Any]:
        if self.reload:
            return await self._reload_rows(state)
        out: dict[str, Any] = {}
        sent, copied = state.get("rows_sent"), state.get("rows_copied")
        out.update({"load_rows_sent": int(sent)} if sent is not None else self._not(
            "load_rows_sent", "the loader's count of rows sent was not recorded"))
        if state.get("passes") is not None:
            out["load_passes"] = int(state["passes"])
        bounds = self._load_bounds()
        if bounds is not None:
            out["load_duration_s"] = round((bounds[1] - bounds[0]) / 1e9, 1)
        try:
            in_table = await self.ctx.adapter.load_table_rows()
        except Exception as exc:  # noqa: BLE001 -- recorded; the rows rule is then not measured
            out.update(self._not("load_rows_in_table", f"the load table's rows could not be counted: "
                                                       f"{type(exc).__name__}: {exc}"[:300]))
            out.update(self._not("load_rows_difference", "the load table's rows could not be counted"))
            return out
        out["load_rows_in_table"] = in_table
        if sent is None:
            out.update(self._not("load_rows_difference", "the loader's count of rows sent was not recorded"))
            return out
        difference = abs(int(in_table) - int(sent))
        if copied is not None:
            difference = max(difference, abs(int(copied) - int(sent)))
        self.ctx.facts["load_rows"] = {"sent": sent, "copied": copied, "in_table": in_table}
        out["load_rows_difference"] = difference
        return out

    def _table_checked(self) -> dict[str, Any]:
        """The integrity check covered the load table and both its indexes (5b: the staging table, which
        has none): they were there when it ran, it ran on the harness database, and none was left out."""
        name = "load_table_checked"
        at = self.ctx.facts.get("load_table_at_check") or {}
        check = self.ctx.facts.get("integrity_check")
        if self.ctx.facts.get("integrity_error") or not check:
            return self._not(name, "the integrity check did not run to completion")
        if at.get("error") or at.get("table") is None:
            return self._not(name, "the load table was not there when the integrity check ran"
                             + (f" ({at['error']})" if at.get("error") else ""))
        excluded = set(check.get("excluded_relations") or [])
        relations = {at["table"], *at.get("indexes", [])}
        indexes_needed = 0 if self.reload else 2
        ok = (len(at.get("indexes") or []) >= indexes_needed and not any(r in excluded or r.split(".")[-1] in excluded
                                                            for r in relations)
              and self.ctx.node.db.dbname in (check.get("databases") or []))
        return {name: ok}

    def _crash_restarts(self, events: list[Any]) -> dict[str, Any]:
        """Server processes that crashed and made the server restart every session, from the engine's own
        log after the load started (as NL-N-I01..I03 count them)."""
        name = "server_crash_restarts"
        patterns = [re.compile(p) for p in self.ctx.adapter.crash_restart_log_patterns()]
        t0 = self.ctx.t0_ns
        if not patterns or t0 is None:
            return self._not(name, "this engine names no crash-restart log lines" if not patterns
                             else "the load's start (T0) was not recorded")
        if not any(e.kind == "log_line" for e in events):
            return self._not(name, "no line of the engine's log reached the harness during the run")
        hits = [e.data.get("line", "") for e in events if e.kind == "log_line" and e.t_mono_ns > t0
                and any(p.search(e.data.get("line", "")) for p in patterns)]
        if hits:
            self.ctx.facts["crash_restart_lines"] = hits[:20]
        return {name: len(hits)}

    def _writer_gap(self, events: list[Any]) -> dict[str, Any]:
        """The longest gap between the write prober's successful writes around the load."""
        name = "writer_max_gap_s"
        bounds = self._load_bounds()
        if bounds is None:
            return self._not(name, "the load window was not recorded")
        since, until = bounds[0] - int(WRITE_GAP_EDGE_S * 1e9), bounds[1] + int(WRITE_GAP_EDGE_S * 1e9)
        ok = sorted(e.t_mono_ns for e in events
                    if e.kind == "write_probe" and e.data.get("ok") and since <= e.t_mono_ns <= until)
        if len(ok) < 2:
            return self._not(name, "the write prober recorded fewer than two successful writes around the load")
        return {name: round(max(b - a for a, b in zip(ok, ok[1:])) / 1e9, 3)}

    async def _leftovers(self) -> dict[str, Any]:
        ctx = self.ctx
        try:
            ctx.facts["load_revert"] = await ctx.adapter.revert_load()
        except Exception as exc:  # noqa: BLE001 -- what is left is read back below either way
            ctx.facts["load_revert"] = {"error": f"{type(exc).__name__}: {exc}"[:300]}
        try:
            left = await ctx.adapter.load_leftovers()
        except Exception as exc:  # noqa: BLE001
            why = f"what the load left could not be read: {type(exc).__name__}: {exc}"[:300]
            return {**self._not("loader_sessions_left", why), **self._not("load_table_left", why)}
        return {"loader_sessions_left": int(left.get("sessions") or 0), "load_table_left": bool(left.get("table"))}

    def run_invalid(self, measured: dict[str, Any]) -> str | None:
        """The harness may have been the limit: the workload driver's loop ran late during the load, or the
        storm fell short while the loader's own process was busy (or not measured)."""
        ctx, bounds = self.ctx, self._load_bounds()
        if bounds is not None:
            driver = [e for e in ctx.events() if e.source == "workload" and e.kind == "driver_load"]
            if driver:
                lag = driver_figures(driver, bounds[0], bounds[1])["driver_loop_lag_max_s"]
                ctx.facts["load_driver_lag_max_s"] = lag
                if lag is None or lag >= DRIVER_LAG_MAX_S:
                    return (f"invalid run: the workload driver's event loop ran {lag} s late during the load (limit "
                            f"{DRIVER_LAG_MAX_S:g} s, NEEDS SIGN-OFF): the harness host may have slowed the customers; "
                            "this run says nothing about the database; its measures are kept as evidence")
        committed = bool((ctx.facts.get("fault_confirmation") or {}).get("committed"))
        short = (measured.get("load_wal_rate_ok") is False or measured.get("load_wal_rate_sustained_ok") is False
                 or (measured.get("fault_confirmed") is False and committed))
        if not short:
            return None
        cpu = measured.get("loader_cpu_pct_mean")
        if isinstance(cpu, (int, float)) and cpu < LOADER_CPU_MAX_PCT:
            return None
        return (f"invalid run: the storm fell short (WAL rate ratio {measured.get('load_wal_rate_ratio')}, forced "
                f"checkpoints {measured.get('forced_checkpoints_counter')}) while the loader's own process averaged "
                f"{cpu}% of a core (limit {LOADER_CPU_MAX_PCT:g}%, NEEDS SIGN-OFF): the harness may have been the limit; "
                "this run says nothing about the database; its measures are kept as evidence")

    def cycles(self) -> list[dict[str, Any]]:
        """The per-cycle evidence table (facts["load_cycles"]), from the events."""
        bounds = self._load_bounds()
        if bounds is None:
            return []
        events = self.ctx.events()
        records = checkpoint_records(self._checkpoint_entries(events, bounds[0]))
        return checkpoint_cycles(records, bounds[0], bounds[1], self._wal_dir_samples(events),
                                 self._workload_samples(events))

    # --- report ----------------------------------------------------------------------------------

    @classmethod
    def summary_lines(cls, r: dict[str, Any]) -> list[str]:
        facts = r.get("facts") or {}
        state = facts.get("bulk_load_state")
        if not state:
            return []
        m = r.get("measured") or {}
        hold, guard, rows = facts.get("hold") or {}, facts.get("load_guard") or {}, facts.get("load_rows") or {}
        reload = state.get("mode") == "reload"
        if reload:
            head = (f"  reload: {m.get('load_rounds')} round(s) committed, {m.get('load_rounds_cancelled')} cancelled, "
                    f"{m.get('load_rounds_failed')} failed, {m.get('load_rounds_short')} short of the file's rows; "
                    f"{m.get('load_rows_sent')} rows sent in {m.get('load_duration_s')} s, ended by {hold.get('ended_by')}; "
                    f"WAL {(m.get('load_wal_bytes') or 0) / GB:.2f} GB; confirmed: {m.get('fault_confirmed')}")
        else:
            head = (f"  load: {m.get('load_rows_sent')} rows sent in {m.get('load_passes')} pass(es) of the file, "
                    f"{m.get('load_duration_s')} s, ended by {hold.get('ended_by')} (committed {hold.get('committed')}); "
                    f"WAL {(m.get('load_wal_bytes') or 0) / GB:.2f} GB of a {(hold.get('wal_target_bytes') or 0) / GB:.2f} GB "
                    f"target; row cap {state.get('row_cap')}; "
                    + (f"{state.get('commits')} commits of {state.get('batch_rows')} rows; " if state.get('batch_rows')
                       else "one transaction; ")
                    + f"confirmed: {m.get('fault_confirmed')}")
        lines = ["", f"bulk load ({(r.get('scenario') or {}).get('id') or 'NL-N-I05a'}):", head,
                 f"  WAL rate: baseline {m.get('baseline_wal_mb_s')} MB/s, first minute "
                 f"{(facts.get('load_wal_rates_mb_s') or {}).get('first_minute')} MB/s, whole load "
                 f"{m.get('load_wal_mb_s')} MB/s; first minute / baseline {m.get('load_wal_rate_ratio')} "
                 f"(ok {m.get('load_wal_rate_ok')})"
                 + (f"; whole load / baseline {m.get('load_wal_rate_ratio_whole')} (ok {m.get('load_wal_rate_sustained_ok')})"
                    if reload else ""),
                 f"  checkpoints: forced by WAL {m.get('forced_checkpoints_logged')} in the log, "
                 f"{m.get('forced_checkpoints_counter')} by the server's counter; incomplete "
                 f"{m.get('checkpoints_incomplete')}; longest {m.get('checkpoint_max_s')} s (checkpoint_timeout "
                 f"{m.get('checkpoint_timeout_s')} s, over it {m.get('checkpoint_over_timeout')})"
                 + (f"; 'too frequently' warnings {facts['checkpoints_too_often']['lines']}"
                    if facts.get("checkpoints_too_often") else ""),
                 f"  WAL directory: peak {(m.get('wal_dir_peak_bytes') or 0) / GB:.2f} GB = {m.get('wal_dir_peak_ratio')} x "
                 f"max_wal_size"]
        for rd in facts.get("load_rounds") or []:
            lines.append(f"  round {rd.get('round')} ({rd.get('outcome')}, from {rd.get('start_s')} s, {rd.get('length_s')} s): "
                         f"TRUNCATE {rd.get('truncate_s')} s, {rd.get('rows')} rows ({rd.get('rows_per_s')}/s), WAL "
                         f"{rd.get('wal_mb')} MB, dead rows at commit {rd.get('dead_rows_at_commit')}, customers p99 "
                         f"around the commit {rd.get('customers_p99_ms_at_commit')} ms")
        for c in facts.get("load_cycles") or []:
            lines.append(f"  cycle {c['cycle']} (from {c['start_s']} s, {c['length_s']} s): WAL directory peak "
                         f"{(c.get('wal_dir_peak_bytes') or 0) / GB:.2f} GB, checkpoint {c.get('checkpoint_total_s')} s "
                         f"(completed {c.get('completed')}), customers p99 {c.get('customers_p99_ms')} ms")
        if reload:
            lines.append(f"  rows: the staging table holds {rows.get('in_table')} of the file's {rows.get('file_rows')} -> "
                         f"difference {m.get('load_rows_difference')}; integrity check covered the table: "
                         f"{m.get('load_table_checked')}")
        else:
            lines.append(f"  rows: sent {rows.get('sent')}, the COPY's count {rows.get('copied')}, in the table "
                         f"{rows.get('in_table')} -> difference {m.get('load_rows_difference')}; integrity check covered "
                         f"the table: {m.get('load_table_checked')}")
        lines.append(f"  loader process CPU mean {m.get('loader_cpu_pct_mean')}% of a core; dead rows held back "
                     f"{m.get('dead_tuples_held_back')}; disk guard: {guard.get('avail_bytes', 0) / GB:.1f} GB free, "
                     f"worst case {guard.get('load_bytes_worst', 0) / GB:.1f} GB + WAL growth "
                     f"{guard.get('wal_growth_bytes', 0) / GB:.1f} GB")
        p90 = facts.get("load_p90_max_ms") or {}
        lines.append(f"  customers: TPS ratio {m.get('oltp_tps_ratio')}  p99 ratio {m.get('oltp_p99_ratio')}  worst "
                     f"1-s p90 ms {p90} (ok {m.get('load_response_time_ok')})  back to normal {m.get('rto_to_slo_s')} s "
                     f"(limit {m.get('back_to_normal_limit_s')} s)  write prober longest gap {m.get('writer_max_gap_s')} s  "
                     f"left: {m.get('loader_sessions_left')} loader sessions, table {m.get('load_table_left')}")
        return lines
