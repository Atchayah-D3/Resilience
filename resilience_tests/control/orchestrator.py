"""The nine-phase orchestrator (Arch §4.2; Framework §7.2, Fig. 9): the eight phases of the
Architecture, with the reset phase before init (Arch §4.2 addition).

    reset -> init -> baseline -> pre_fault -> fault_inject (T0) -> recovery (T1)
          -> validate -> report -> cleanup

Every phase is bounded by the profile's phase timeout (Arch §15). Any failure ends the run
and still produces a report and a cleanup; a run can end `passed`, `failed` (verdict),
`aborted` (safety / steady state / abort_if), `error` (harness or environment defect), or
`stopped_before_fault` (dry run of the pre-fault phases -- never a verdict).
"""

from __future__ import annotations

import asyncio
import errno
import fcntl
import socket
import os
import sys
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from catalog.schema import DEFAULT_DRIVER_SECTION, FAULT_DRIVER_SECTION
from resilience_tests.adapters import postgresql  # noqa: F401  (registers the adapter)
from resilience_tests.adapters.base import Capability, ServerSettingsRefused, adapter_for
from resilience_tests.analysis import report as report_mod
from resilience_tests.analysis import threshold_eval
from resilience_tests.analysis.elle_checker import ElleChecker
from resilience_tests.analysis.predicates import NOT_APPLICABLE, NOT_MEASURED
from resilience_tests.analysis import rto_decomposer
from resilience_tests.analysis.cycles import repeated_fault_measures
from resilience_tests.analysis.rto_decomposer import (
    Baseline,
    baseline_slo_check,
    decompose,
    first_write_after,
    write_recovery,
)
from resilience_tests.control.faults import (PhaseAbort, during_behaviour, fault_behaviour, run_server_settings,
                                          summary_sections)
from resilience_tests.control.faults.base import Sampler
from resilience_tests.control.killswitch import ledger_for, revert_outstanding
from resilience_tests.control.target_lock import TargetBusy, TargetLock  # noqa: F401  (TargetBusy re-exported)
from resilience_tests.control.ledger import InjectionLedger, LedgerEntry
from resilience_tests.control.matrix import RunPlanItem, missing_infra, not_built_reason
from resilience_tests.control.profile import EnvProfile
from resilience_tests.control.reset import resolve_reset
from resilience_tests.control.safety import SafetyController, SafetyViolation
from resilience_tests.execution import injectors  # noqa: F401  (registers drivers)
from resilience_tests.execution.injectors.base import FaultInjector, FaultNotLanded, resolve
from resilience_tests.execution.injectors.server_settings import SERVER_SETTINGS, OsSshServerSettingsDriver
from resilience_tests.analysis import activity as activity_mod
from resilience_tests.execution.probes.service_load import ServiceLoadSampler
from resilience_tests.execution.probes.activity import DbActivitySampler, HostStatsSampler
from resilience_tests.execution.probes.probers import (
    DiskUsageProber,
    LogTailer,
    ReadProber,
    WriteProber,
    measure_clock_offset,
)
from resilience_tests.execution.remote import run_once
from resilience_tests.execution.workload.attached import (
    INIT_MARKERS_FILE,
    PAYMENT_SINCE_MARGIN_S,
    VALIDATE_MARKERS_FILE,
    AttachedWorkload,
    AttachRefused,
    CutOff,
    SpanCheckAdapter,
    compare_snapshots,
    find_folder,
)
from resilience_tests.execution.workload import calibration, recovered
from resilience_tests.execution.workload.markers import DB_MARKERS_FILE
from resilience_tests.execution.workload.service import endchecks
from resilience_tests.execution.workload.contract import WorkloadDriverContract
from resilience_tests.execution.workload.service.windows import PERCENTILE_NOTE
from resilience_tests.execution.workload.driver import MeasuredWindow
from resilience_tests.execution.workload.history_writer import HistoryWriter
from resilience_tests.execution.workload.hooks import (
    NoProfileHooks,
    fault_runs_reason,
    hooks_for,
    make_workload_driver,
    required_capabilities,
    split_checks,
)
from resilience_tests.execution.workload.markers import MarkerJournals, diff_from_journals, write_db_markers
from resilience_tests.execution.workload.service.state import WorkloadRunning
from resilience_tests.execution.workload.service.state import refuse_if_running as refuse_if_workload_running
from resilience_tests.observability.event_stream import EventStream
from resilience_tests.observability.event_stream import Event
from resilience_tests.observability.observer import NoObserver, RunObserver, marker_time, observer_for

EVENTS_FILE = "events.jsonl"
INTEGRITY_FILE = "integrity.txt"
HISTORY_FILE = "history.edn"
ELLE_DIR = "elle"
WORKLOAD_RAMP_S = 1.0  # one sample period after every worker has connected (see _p_baseline)
RECOVERY_POLL_S = 1.0
# init's extra time when a scenario's server_settings need a restart (the adapter's own restart
# and readiness bounds, configuration.py RESTART_TIMEOUT_S + READY_TIMEOUT_S, plus margin); a
# configuration reload needs none
SERVER_SETTINGS_EXTENSION_S = 400.0
# Attached, before the baseline: how long to wait for the common workload to be back to normal
# (Framework §6.2, recovered.py), as long as the health check between scenarios waits
# (common_workload.HEALTH_WAIT_S), and how often to look
BACK_TO_NORMAL_WAIT_S = 600.0
BACK_TO_NORMAL_POLL_S = 5.0
# A baseline not normal against the calibration: before it is measured again, the workload's own
# last baseline-length window must lie inside the calibrated edge of normal, waited for this long
# (as long as the back-to-normal wait). The 1-second samples are read from the end of the file:
# about 4-6 KB each, so this many bytes per second of the window.
INSIDE_EDGE_WAIT_S = 600.0
SAMPLE_BYTES_PER_S = 8 * 1024
ABORT_POLL_S = 1.0
RECOVERY_EXIT_MARGIN_S = 5.0  # leave the recovery loop before its phase timeout fires
# A kill attempt that changed nothing (the targeted process ended first) is retried this many
# times within one cycle; it never counts as a kill.
MAX_LANDING_ATTEMPTS = 3


# The workload checks the end checks return (service/endchecks.run_end_checks, tpcc/checks.py)
TPCC_END_MEASURES = ("partial_commits", "aborted_markers_present", "tpcc_consistency_violations")

# TargetBusy: another run holds this target. Two runs against one node corrupt each other's
# measurements (the second run's init truncates the first run's marker table), so the harness
# refuses rather than producing numbers nobody can trust. Raised by the driver host's own lock
# and by the lock on the target host (target_lock.py), which also sees other harness hosts.


@dataclass(frozen=True)
class RunOptions:
    target_is_disposable: bool = False
    stop_before_fault: bool = False
    # disclosed in the report when the run changed the scenario (e.g. --tpcc-warehouses)
    workload_note: str | None = None
    # load the workload's data again even when it is fine (--tpcc-fresh-load)
    tpcc_fresh_load: bool = False
    # attach to the running common workload instead of starting the scenario's own (specs/007)
    attach_workload: bool = False
    # run a scenario with a starting size (max_data_growth_pct) on grown data on purpose (--allow-data-growth)
    allow_data_growth: bool = False


@dataclass
class PhaseRecord:
    phase: str
    outcome: str = "running"
    t_wall_start: float = 0.0
    duration_s: float = 0.0
    error: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)


class TestOrchestrator:
    __test__ = False  # not a pytest class

    RUN_PHASES = ("reset", "init", "baseline", "pre_fault", "fault_inject", "recovery", "validate")

    def __init__(self, item: RunPlanItem, profile: EnvProfile, options: RunOptions) -> None:
        self.item = item
        self.scenario = item.scenario
        self.node = item.node
        self.profile = profile
        self.options = options
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        self.run_id = f"{self.scenario.id}-{stamp}-{uuid.uuid4().hex[:6]}"
        self.run_dir = Path(profile.driver_host.run_dir) / self.run_id
        self.safety = SafetyController(profile, self.scenario, target_is_disposable=options.target_is_disposable)
        self.adapter = adapter_for(profile.database.engine, self.node)
        self._ledger: InjectionLedger | None = None
        self.stream: EventStream | None = None
        self.journals: MarkerJournals | None = None
        self.history: HistoryWriter | None = None
        self.workload: WorkloadDriverContract | None = None
        # the running common workload this run is attached to (RunOptions.attach_workload)
        self.attached: AttachedWorkload | None = None
        self._init_snapshot: CutOff | None = None   # the database's markers at init, when attached
        self._init_db_clock: Any = None              # the database's clock just before it (TPC-C payment check)
        self._restart_wall: float | None = None      # when init's restart for server settings ended (none: no restart)
        self.calibration: dict[str, Any] | None = None   # the calibrated normal an attached run is judged against
        self.write_prober: WriteProber | None = None
        self.log_tailer: LogTailer | None = None
        self.disk_prober: DiskUsageProber | None = None
        self.read_prober: ReadProber | None = None
        # database and host activity, every second, for every scenario (analysis/activity.py)
        self.activity_samplers: list[Sampler] = []
        # monotonic ns: load_start, baseline_start, baseline_end -- the windows the activity is summarised over
        self.windows_ns: dict[str, int] = {}
        self.fault_samplers: list[Sampler] = []   # the fault behaviour's own background measurements
        self.injector: FaultInjector | None = None
        self.abort_task: asyncio.Task[None] | None = None
        self.phases: list[PhaseRecord] = []
        self.disclosures: list[str] = list(profile.disclosures)
        self.baseline: MeasuredWindow | None = None
        self.t0_ns: int | None = None
        self.t1_ns: int | None = None
        self.measured: dict[str, Any] = {}
        self.verdict: threshold_eval.Verdict | None = None
        self.facts: dict[str, Any] = {}
        self.abort_checks: list[dict[str, Any]] = []
        # why a measure is NOT_MEASURED, by name -- reported with the failing predicate
        self.not_measured: dict[str, str] = {}
        self._abort_reason: str | None = None
        self._current_phase: asyncio.Task[Any] | None = None
        self._phase_bound: asyncio.Timeout | None = None     # the running phase's bound (extendable)
        self._phase_extra_s = 0.0
        self._lock_fh: Any = None
        self._remote_lock: TargetLock | None = None   # the lock on the target host, while held
        self._target_lock_info: dict[str, Any] = {}    # what taking it found (e.g. a stale lock taken over)
        # L4 (Arch §9): the environment's metrics stack -- context only, never a pass/fail source
        self.observer: RunObserver = NoObserver()
        self._run_start_wall = 0.0
        self._workload_failure: str | None = None
        self.cycle_t0s: list[int] = []          # one T0 per crash cycle (Framework NL-C-05)
        self.cycle_details: list[dict[str, Any]] = []
        self.footprints: list[dict[str, Any]] = []
        self.redo_at_t0: list[int | None] = []  # WAL left to replay, sampled before each injection
        self._cycle_entries: dict[int | None, LedgerEntry] = {}   # each injection's ledger entry
        self._inject_detail: dict[str, Any] = {}                  # the latest injection's detail
        # what this fault type, and the operation it must land inside, add to the phases
        self.fault_behaviour = fault_behaviour(self)
        self.during_behaviour = during_behaviour(self)
        self.workload_hooks = NoProfileHooks()   # replaced in init by the profile's own hooks

    @property
    def ledger(self) -> InjectionLedger:
        # created lazily: the driver-host check must report a clear error before anything
        # touches the driver host's filesystem.
        if self._ledger is None:
            self._ledger = ledger_for(self.profile)
        return self._ledger

    # ------------------------------------------------------------------ driver

    def _acquire_target_lock(self) -> None:
        """One run at a time per (profile, node). The lock lives on the driver host and is
        released by the OS if the harness dies, so a crash cannot block future runs."""
        path = Path(self.profile.driver_host.run_dir) / f".lock-{self.profile.name}-{self.node.name}"
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_fh = path.open("a+")
        try:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            self._lock_fh.seek(0)
            holder = self._lock_fh.read().strip() or "unknown run"
            self._lock_fh.close()
            self._lock_fh = None
            raise TargetBusy(f"{self.node.name} is already in use by {holder}; wait for it to finish")
        self._lock_fh.truncate(0)
        self._lock_fh.write(f"{self.run_id} pid={os.getpid()}\n")
        self._lock_fh.flush()

    def _release_target_lock(self) -> None:
        if self._lock_fh is not None:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
            self._lock_fh.close()
            self._lock_fh = None

    async def _finish_observation(self, status: str) -> None:
        """The run as one region on the dashboards, its metrics copied into the run folder and the
        dashboard link for the report (observer.py). Context only: recorded as facts, and what
        could not be done is disclosed -- the status is never touched."""
        facts = await self.observer.finish(self.run_dir, self._run_start_wall, time.time(), status)
        if facts:
            self.facts["observability"] = facts
            if facts.get("disclosure"):
                self.disclosures.append(facts["disclosure"])

    async def _acquire_remote_lock(self) -> None:
        """The lock on the target host (safety.target_lock), seen by every harness host. Taken
        after the driver host's own lock and before anything is written; held until cleanup is
        over. Raises TargetBusy, naming the holder."""
        spec = self.profile.safety.target_lock
        if spec is None:
            return
        lock = TargetLock(self.node, spec, run_id=self.run_id, scenario=self.scenario.id, profile=self.profile.name)
        self._target_lock_info = await lock.acquire()
        self._remote_lock = lock
        lock.start_heartbeat()

    async def _release_remote_lock(self) -> None:
        lock, self._remote_lock = self._remote_lock, None
        if lock is None:
            return
        try:
            self.facts["target_lock"] = {**self._target_lock_info, **await lock.release(),
                                         **({"lost": lock.lost} if lock.lost else {})}
        except Exception as exc:  # noqa: BLE001 -- a lock left behind is taken over once its heartbeat is stale
            self.facts["target_lock"] = {"release_error": f"{type(exc).__name__}: {exc}"}

    async def run(self) -> dict[str, Any]:
        self._assert_on_driver_host()
        # before the lock: this refuses outright, and a held lock would then make every later
        # scenario on this node report the target as busy
        self._refuse_if_already_faulted()
        self._acquire_target_lock()
        try:
            await self._acquire_remote_lock()
        except BaseException:
            self._release_target_lock()
            raise
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.stream = EventStream(self.run_dir / EVENTS_FILE)
        # attached before run_start, so the dashboards mark the run from its first event
        self.observer = observer_for(self.profile, self.node, run_id=self.run_id, scenario=self.scenario.id)
        self.disclosures.extend(await self.observer.start(self.stream))
        self._run_start_wall = time.time()
        self.stream.emit("orchestrator", "run_start", run_id=self.run_id, scenario=self.scenario.id,
                         profile=self.profile.name, node=self.node.name, options=asdict(self.options))
        status, error = "error", None
        try:
            for phase in self.RUN_PHASES:
                if phase == "fault_inject" and self.options.stop_before_fault:
                    status = "stopped_before_fault"
                    break
                await self._phase(phase)
            else:
                assert self.verdict is not None
                status = "passed" if self.verdict.passed else "failed"
        except (SafetyViolation, PhaseAbort) as exc:
            status, error = "aborted", str(exc)
        except Exception as exc:  # noqa: BLE001 -- recorded in the report, then cleanup runs
            status, error = "error", f"{type(exc).__name__}: {exc}"
        except BaseException:
            # Interrupted (Ctrl-C / cancellation): still never strand a node in a faulted state.
            await asyncio.shield(self._emergency_cleanup())
            await asyncio.shield(self.observer.close())
            await asyncio.shield(self._release_remote_lock())
            self._release_target_lock()
            raise
        if self._abort_reason and status in ("error", "aborted"):
            status, error = "aborted", self._abort_reason
        self._summarize_activity()
        results = self._results(status, error)
        await self._phase("report", results=results, swallow=True)
        await self._phase("cleanup", swallow=True)
        if self.attached is not None:
            self.attached.mark("run_end", run_id=self.run_id, scenario=self.scenario.id)
            if self.attached.mark_problems:
                self.facts["common_workload_marks"] = list(self.attached.mark_problems)
        status, error = self._after_cleanup(status, error)
        await self._release_remote_lock()       # after cleanup: the target is ours until it is clean
        await self._finish_observation(status)
        results = self._results(status, error)  # final: includes the cleanup record
        self._write_results(results)
        self._close_stream()
        self._release_target_lock()
        return results

    async def _phase(self, name: str, *, swallow: bool = False, **kwargs: Any) -> None:
        assert self.stream is not None
        rec = PhaseRecord(name, t_wall_start=time.time())
        self.phases.append(rec)
        self.stream.emit("orchestrator", "phase_start", phase=name)
        t = time.monotonic()
        task = asyncio.create_task(getattr(self, f"_p_{name}")(**kwargs), name=f"phase:{name}")
        self._current_phase = task
        try:
            try:
                async with asyncio.timeout(self._phase_budget(name)) as bound:
                    self._phase_bound, self._phase_extra_s = bound, 0.0
                    detail = await task
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if self._abort_reason and task.cancelled() and not (current and current.cancelling()):
                    raise PhaseAbort(self._abort_reason) from None  # abort_if fired: a finding, not a crash
                raise
            rec.outcome, rec.detail = "ok", detail or {}
        except PhaseAbort as exc:
            rec.outcome, rec.error = "aborted", str(exc)
            if not swallow:
                raise
        except TimeoutError:
            rec.outcome, rec.error = "timeout", f"phase exceeded {self._phase_budget(name) + self._phase_extra_s:.0f} s"
            if not swallow:
                raise PhaseAbort(f"{name}: {rec.error}") from None
        except Exception as exc:
            rec.outcome, rec.error = "failed", f"{type(exc).__name__}: {exc}"
            if not swallow:
                raise
        finally:
            rec.duration_s = time.monotonic() - t
            self.stream.emit("orchestrator", "phase_end", phase=name, outcome=rec.outcome, error=rec.error)

    def _extend_phase(self, seconds: float, why: str) -> None:
        """More time for the running phase, for work whose length comes from a measurement of
        this target (a workload data reload). Still bounded; recorded in the evidence."""
        assert self.stream is not None and self._phase_bound is not None
        when = self._phase_bound.when()
        if when is not None:
            self._phase_bound.reschedule(when + seconds)
        self._phase_extra_s += seconds
        self.stream.emit("orchestrator", "phase_extended", seconds=round(seconds, 1), why=why)

    def _refuse_if_already_faulted(self) -> None:
        """Refuse to start on a node that still carries an injection from an earlier run.

        The target lock stops two runs overlapping; it says nothing about a previous run that
        died leaving a fault applied. Measuring a baseline on a node whose service is stopped,
        or whose configuration the harness changed, produces numbers that describe neither the
        product nor the fault under test (Arch §15)."""
        stale = [e for e in self.ledger.outstanding() if e.node == self.node.name]
        if not stale:
            return
        detail = ", ".join(f"{e.fault_type} ({e.state}, run {e.run_id})" for e in stale)
        raise SafetyViolation(
            f"{self.node.name} still carries an injection from an earlier run: {detail}. "
            f"Revert it before measuring anything here: "
            f"python -m resilience_tests.control.killswitch --env {self.profile.name}"
        )

    def _phase_budget(self, name: str) -> float:
        """Every phase is bounded by the machine file. A repeated scenario runs its fault
        phase `cycles` times, so its bound is the profile's per-fault bound multiplied by the
        declared cycles plus the settle time between them -- still profile-derived, never a
        number chosen here. A fault held inside a phase adds its hold to that phase's bound."""
        base = self.profile.phase_timeouts_s[name] + self.fault_behaviour.phase_extension_s(name)
        if name == "baseline":
            base += self.scenario.steady_state.warmup_s    # the unmeasured warm-up runs in this phase
        r = self.scenario.repeat
        if name == "fault_inject" and r is not None:
            return r.cycles * (base + r.interval_s)
        return base

    def _assert_on_driver_host(self) -> None:
        """Arch §6.2: journals must be on the driver host, never on a target. Binding the
        declared driver-host address succeeds only if it is local to this machine."""
        host = self.profile.driver_host.host
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            try:
                s.bind((host, 0))
            except OSError:
                raise SafetyViolation(
                    f"this machine is not the profile's driver host {host}; run the harness there (Arch §6.2)"
                ) from None

    # ------------------------------------------------------------------ phases

    async def _p_reset(self) -> dict[str, Any]:
        detail = await resolve_reset(self.profile).reset(self.node)
        if "disclosure" in detail:
            disc = detail["disclosure"]
            if not any("baseline reset" in d.lower() for d in self.disclosures) or "baseline reset" not in disc.lower():
                self.disclosures.append(disc)
        return detail

    async def _p_init(self) -> dict[str, Any]:
        assert self.stream is not None
        not_built = not_built_reason(self.scenario)
        if not_built:
            # the run plan skips these too; refused here before anything is applied, so a direct
            # run can never report a pass for a fault it did not inject
            raise PhaseAbort(not_built)
        if self.options.workload_note:
            self.disclosures.append(self.options.workload_note)
        # a workload whose checks after a fault are not built yet may only be dry-run
        dry_only = fault_runs_reason(self.scenario.workload)
        if dry_only and not self.options.stop_before_fault:
            raise PhaseAbort(dry_only)
        # the workload profile's own engine needs (the run plan skips these too)
        workload_missing = sorted(required_capabilities(self.scenario.workload)
                                  - {c.value for c in self.adapter.capabilities})
        if workload_missing:
            raise PhaseAbort(f"engine {self.adapter.engine!r} lacks {', '.join(workload_missing)}, "
                             f"which workload profile {self.scenario.workload.profile!r} needs")
        lacking = missing_infra(self.scenario, self.profile)
        if lacking:
            # the run plan skips these; refused here too, so a direct run cannot measure a
            # scenario on infrastructure it cannot be run to specification on
            raise PhaseAbort(f"blocked by infrastructure: profile {self.profile.name!r} does not provide "
                             f"{', '.join(lacking)} (docs/infra-requirements.md)")
        self.safety.check_static([self.node])
        # The common long-running workload (specs/007) owns the marker table, the TPC-C data and the
        # clerks while it runs; this run would empty the first, may reload the second and starts its
        # own clerks. Scenarios attach to that workload in the next story; until then, refused.
        if self.options.attach_workload:
            self._attach_workload()
        else:
            try:
                await refuse_if_workload_running(self.profile, self.node, f"scenario {self.scenario.id}")
            except WorkloadRunning as exc:
                raise PhaseAbort(str(exc)) from None
        hostname = (await run_once(self.node.ssh, "hostname", timeout_s=15)).stdout.strip()
        sentinel = await self.adapter.sentinel(self.profile.safety.sentinel_table, hostname)
        self.facts["fingerprint"] = self.safety.check_fingerprint(self.node, hostname, sentinel)

        settings = await self.adapter.durability_settings()
        self.facts["engine"] = self.adapter.engine
        self.facts["capabilities"] = sorted(c.value for c in self.adapter.capabilities)
        self.facts["settings"] = settings
        # Each engine decides what makes a result uncertifiable (e.g. page checksums off).
        blockers = await self.adapter.certification_blockers()
        if blockers:
            raise PhaseAbort("; ".join(blockers))

        self.facts["clock_offset_s"] = await measure_clock_offset(self.node, self.stream)

        section = FAULT_DRIVER_SECTION.get(self.scenario.fault.type, DEFAULT_DRIVER_SECTION)
        self.injector = resolve(self.scenario.fault, self.profile)
        self.injector.configure(self.scenario.fault, self.scenario.repeat, self.adapter)
        self.facts["fault_driver"] = {"section": section, "driver": self.injector.driver_name}

        # Integrity counters are cumulative in most engines; the run is judged on its own delta.
        self.facts["integrity_baseline"] = await self.adapter.mark_integrity_baseline()
        if self.attached is not None:
            # never the workload's tables (markers, churn): the running workload writes them
            await self.adapter.prepare_scenario_state()
        else:
            await self.adapter.prepare_harness_state()
        grants = self.adapter.harness_grants
        if grants:
            self.disclosures.append(
                f"Harness role {self.node.db.user!r} was granted {', '.join(grants)} on the target; "
                "the grant persists after the run (it is not revoked at cleanup)")
        if self.during_behaviour is not None:
            await self.during_behaviour.prepare()
        # Read-only: the settings that decide how this fault plays out are recorded, never
        # changed -- a result measured against a configuration the harness chose describes a
        # deployment nobody runs.
        observed = await self.fault_behaviour.observe_settings()
        if self.during_behaviour is not None:
            observed = {**observed, **await self.during_behaviour.observe_settings()}
        if observed:
            self.facts["scenario_observed"] = observed
            self.disclosures.append(
                f"Observed deployment configuration (not modified): "
                f"{', '.join(f'{k}={v}' for k, v in sorted(observed.items()))}"
            )
        if self.during_behaviour is not None:
            self.during_behaviour.check_settings(observed)
        deviations = await self.adapter.config_deviations()
        self.facts["config_deviations"] = deviations
        if deviations is None:
            self.disclosures.append(f"Engine {self.adapter.engine!r} cannot report configuration "
                                    "deviations, so none are listed; that is not evidence there are none.")
        elif deviations:
            self.disclosures.append(
                f"Configuration deviation in postgresql.auto.conf: "
                f"{', '.join(f'{k}={v}' for k, v in sorted(deviations.items()))}"
            )
        # before anything is changed on the target: the calibrated normal this run is judged against
        await self._load_calibration()
        # after the deployment's settings were recorded above, before the workload's data and the
        # baseline: the run is measured under the settings it declares
        await self._apply_server_settings()
        if self.attached is not None:
            await self._init_attached()
            return {"hostname": hostname, "settings": settings}
        # Profile hooks (docs/tpcc-contract.md §6): the custom workload's do nothing.
        self.workload_hooks = hooks_for(self.scenario.workload)
        # after the target checks above: a reset writes to the target
        reset = await self.workload_hooks.reset_data(self.adapter, self._extend_phase,
                                                     fresh=self.options.tpcc_fresh_load)
        if reset:
            self.disclosures.extend(reset.pop("_disclosures", []))
            self.facts["workload_reset"] = reset
        prepared = await self.workload_hooks.prepare(self.adapter)
        if prepared:
            self.disclosures.extend(prepared.pop("_disclosures", []))
            self.facts["workload_prepare"] = prepared
        if self.scenario.workload.session:
            self.disclosures.append(
                "Each workload connection set its own session settings: "
                + ", ".join(f"{k}={v}" for k, v in sorted(self.scenario.workload.session.items()))
                + " (on the client connections only; no role or server setting was changed)")
        # the fault's own readiness, now that the workload's data is in place (FaultBehaviour.check_ready)
        await self.fault_behaviour.check_ready()
        self.journals = MarkerJournals(self.run_dir)
        if self.scenario.workload.history == "list_append":
            self.history = HistoryWriter(self.run_dir / HISTORY_FILE)
        self.workload = make_workload_driver(self.adapter, self.scenario.workload, self.journals, self.stream,
                                             history=self.history, hooks=self.workload_hooks)
        return {"hostname": hostname, "settings": settings}

    def _attach_workload(self) -> None:
        """Find the running common workload, check it is healthy and the one the scenario declares,
        and refuse (before anything is applied) when it is not."""
        assert self.stream is not None
        try:
            folder = find_folder(self.profile, self.node)
        except AttachRefused as exc:
            raise PhaseAbort(str(exc)) from None
        attached = AttachedWorkload(folder, self.stream)
        problems = attached.match_problems(self.scenario.workload, self.profile.name, self.node.name)
        # back to normal is waited for between scenarios (common_workload.py) and judged at the
        # baseline (_p_baseline), where the baseline window opens -- not refused here a moment earlier
        problems += attached.health_problems(check_recovery=False)
        self.facts["common_workload"] = attached.describe()
        if problems:
            raise PhaseAbort(f"cannot attach to the common workload in {folder}: " + "; ".join(problems))
        self.attached = attached
        # before anything is changed (server settings restart the database): from here on, the
        # workload's own baseline does not count what this scenario does to it, and the run copies
        # the workload's events from this moment
        attached.mark("run_start", run_id=self.run_id, scenario=self.scenario.id)
        attached.copy_from_now()

    async def _init_attached(self) -> None:
        """init's workload part when attached: nothing is reset, loaded or started -- the running
        workload did that once at its start. Recorded: what it runs, and the commits an earlier
        scenario already lost (this run is charged only with losses that appear after it)."""
        attached = self.attached
        assert attached is not None and self.stream is not None
        # the workload's checks after the fault run in validate on this scenario's span
        # (service/endchecks.run_end_checks), not through the profile's hooks
        self.workload_hooks = NoProfileHooks()
        d = attached.describe()
        self.disclosures.append(
            f"Attached to the running common workload {d['id']} ({d['folder']}): profile {d['profile']}, "
            f"{d['clerks']} clerks, {d['rate_tps']} TPS"
            + (f", {d['warehouses']} warehouses" if d.get("warehouses") else "")
            + (f" (the clerks use warehouses 1-{d['active_warehouses']}; "
               f"{d['extra_warehouses'][0]}-{d['extra_warehouses'][1]} only the fault reads)"
               if d.get("extra_warehouses") else "")
            + "; this run neither started, warmed up nor stopped it, and its own workload section's sizes and "
              "rate were not used.")
        # the TPC-C layout the running workload's clerks use, for the fault (e.g. NL-N-I01's index
        # reports read the extra warehouses): what a run's own workload hands over at prepare
        if attached.tpcc_layout is not None:
            self.adapter.set_tpcc_layout(attached.tpcc_layout)
        if d.get("session"):
            self.disclosures.append("The common workload's connections set their own session settings: "
                                    + ", ".join(f"{k}={v}" for k, v in sorted(d["session"].items())))
        self.disclosures.append(f"Window figures (baseline, hold) come from the common workload's 1-second "
                                f"samples: {PERCENTILE_NOTE}.")
        if attached.used.get("profile") == "tpcc":
            self.disclosures.append("The TPC-C consistency rules after the fault cover everything the common workload "
                                    "did since its start (earlier scenarios included), compared with the database at "
                                    "the cut-off moment while the workload kept writing. The per-payment check covers "
                                    "this scenario's acknowledged Payments, against the history rows written from "
                                    f"{PAYMENT_SINCE_MARGIN_S:g} s before the init snapshot.")
        await self.fault_behaviour.check_ready()
        # the database before this scenario: compared with the validate snapshot, it shows what was
        # lost DURING the scenario (losses an earlier scenario left are already missing from it)
        if attached.used.get("profile") == "tpcc":
            try:
                self._init_db_clock = await self.adapter.tpcc_clock()
            except Exception as exc:  # noqa: BLE001 -- recorded; the payment check then starts at the workload's start
                self.facts["init_db_clock_error"] = f"{type(exc).__name__}: {exc}"
        self._init_snapshot = await attached.cut_off(self.adapter, self.run_dir / INIT_MARKERS_FILE, settle_s=0)
        self.facts["init_snapshot"] = self._init_snapshot.facts()
        self.stream.subscribe(self._mark_on_event)
        self.workload = attached

    async def _attached_end_checks(self, m: dict[str, Any]) -> tuple[str | None, dict[str, Any] | None]:
        """Validate's lost-commit and workload checks when attached (handover-attach §validate):
        the validate snapshot (markers streamed to a file + TPC-C order count), the snapshots
        compared (what appeared during the scenario; what was there before and is gone), this
        scenario's journal lines copied by time, and then the workload service's own end checks
        (service/endchecks.run_end_checks) on them -- compared in the database in batches, so the
        harness's memory does not grow with the workload's size. Returns (journal problem, the
        end checks' result for the TPC-C measures)."""
        attached, init = self.attached, self._init_snapshot
        assert attached is not None and init is not None
        step = self._validate_step
        try:
            t = step("database snapshot: reading every marker in the database (all of the common "
                     "workload's, since its start) while the workload keeps writing")
            cut = await attached.cut_off(self.adapter, self.run_dir / VALIDATE_MARKERS_FILE)
            read = f" read in {cut.read_s:.0f} s" if cut.read_s is not None else ""
            t = step(f"database snapshot taken: {cut.count:,} markers{read} "
                     "(then a pause for the last acknowledgements)", since=t)
            attached.copy_span(init, cut, self.run_dir)
            t = step("this scenario's journal lines copied: " + ", ".join(
                f"{name.split('.')[0]} {n:,}" for name, n in sorted(cut.lines.items())), since=t)
            snaps = compare_snapshots(init.file, cut.file, self.run_dir / DB_MARKERS_FILE)
            t = step("snapshots compared (before the scenario and now)", since=t)
            self.facts["validate_snapshot"] = cut.facts()
            self.facts["markers_db_file"] = snaps["new_file"]
            span = SpanCheckAdapter(self.adapter, init, cut)
            tpcc = None
            if attached.used.get("profile") == "tpcc":
                hooks = attached.tpcc_hooks(self._init_db_clock)
                self.facts["payment_check_since"] = str(hooks.history_since)
                tpcc = endchecks.TpccInputs(orders_before=init.current_orders, history_since=hooks.history_since,
                                            warehouses=int((attached.used.get("tpcc") or {}).get("warehouses") or 0))
            t = step("end checks started: this scenario's journal lines compared with the database"
                     + (", then the TPC-C rules on all the data" if tpcc is not None else ""))
            result = await endchecks.run_end_checks(span, self.run_dir, tpcc=tpcc, markers_from_file=True,
                                                    step=step)
            step("end checks done", since=t)
        except Exception as exc:  # noqa: BLE001 -- recorded; the measures then count as missing
            self.facts["markers_error"] = f"{type(exc).__name__}: {exc}"
            step(f"lost-commit check failed: {type(exc).__name__}: {exc}"[:300])
            return None, None          # the snapshot files are kept: the evidence of what went wrong
        # The two full snapshots (the whole marker table, twice) are not kept once compared: their
        # count and SHA-256 are in the facts, and what this run is judged on -- the markers that
        # appeared during it (markers_db.txt.gz) and its journal lines -- stays in the run folder.
        for snapshot in (init.file, cut.file):
            snapshot.unlink(missing_ok=True)
        end = result.end
        self.facts["journal_check"] = {**result.facts.get("journal_check", {}),
                                       "excluded_in_flight_at_init": dict(span.excluded),
                                       "in_flight_at_validate": dict(span.in_flight_at_validate),
                                       **({"temp_space": result.facts["temp_space"]} if "temp_space" in result.facts else {})}
        markers = dict(end.get("markers") or {})
        markers.update({"lost_of_this_scenario": markers.get("lost_count", 0),
                        "destroyed_older": snaps["destroyed_listed"], "destroyed_older_count": snaps["destroyed"],
                        "phantom_count": end.get("phantom")})
        self.facts["markers"] = markers
        errors = end.get("_errors") or []
        if errors:
            self.facts["markers_error"] = "; ".join(errors)
        if end.get("rpo_txn") is None:
            if markers.get("torn_journal_lines") or markers.get("unjournalled_ack"):
                return (f"marker journals inconsistent (unjournalled acks {markers.get('unjournalled_ack')}, "
                        f"torn lines {markers.get('torn_journal_lines')}); RPO cannot be evaluated"), end
            return None, end
        # this scenario's acknowledged commits that are missing, plus commits that were in the
        # database before the scenario and are gone now (however old)
        m["rpo_txn"] = int(end["rpo_txn"]) + snaps["destroyed"]
        m["indeterminate_txn"] = int(markers.get("indeterminate", 0))
        return None, end

    def _validate_step(self, text: str, since: float | None = None) -> float:
        """One step of validate started or ended, as an event the watch window shows: a validate
        that takes many minutes (attached: the snapshot, the end checks and pg_amcheck on the whole
        database while the workload keeps writing) shows which step it is in and how long each
        took. Evidence only: no measure is read from it. Returns the monotonic time now, for the
        next call's `since` (the step's duration, took_s)."""
        now = time.monotonic()
        if self.stream is not None:
            self.stream.emit("orchestrator", "validate_step", text=text,
                             **({"took_s": round(now - since, 1)} if since is not None else {}))
        return now

    async def _await_back_to_normal(self, wait_s: float = BACK_TO_NORMAL_WAIT_S,
                                    poll_s: float = BACK_TO_NORMAL_POLL_S) -> None:
        """Attached: the baseline is taken only on a workload back to normal after any earlier fault
        on it (recovered.py, Framework §6.2). Waited for, bounded like the health check between
        scenarios, never judged from one look: right after init the last 60 s may still hold the
        previous scenario's tail or, after a restart in init (server settings), the restart's
        reconnects -- so after a restart one whole window first passes without it. Recorded either
        way; a baseline that cannot be shown to be normal within the bound is not measured (the run
        stops, never judged). Then the baseline mark: from here on this run's start-up is over."""
        assert self.attached is not None and self.stream is not None
        t = time.monotonic()
        if self._restart_wall is not None:
            pause = self._restart_wall + recovered.WINDOW_S - time.time()
            if pause > 0:
                self._extend_phase(pause, "one whole back-to-normal window after the restart in init")
                await asyncio.sleep(pause)
        deadline = time.monotonic() + wait_s
        extended = False
        while True:
            result = self.attached.recovery()
            normal = result.get("needed") is False or (not result.get("error") and bool(result.get("ok")))
            if normal or time.monotonic() >= deadline:
                break
            if not extended:
                self._extend_phase(wait_s, "waiting until the workload is back to normal before the baseline")
                extended = True
            await asyncio.sleep(poll_s)
        waited = round(time.monotonic() - t, 1)
        result = {**result, "waited_s": waited}
        self.facts["back_to_normal_before_baseline"] = result
        self.stream.emit("orchestrator", "back_to_normal_check", **result)
        self.disclosures.append(recovered.describe(result) + (f" (waited {waited:.0f} s)" if waited >= 1 else ""))
        if not normal:
            why = result.get("error") or "; ".join(result.get("problems") or [])
            raise PhaseAbort(f"the baseline would not be normal after waiting {waited:.0f} s: {why}")
        self.attached.mark("baseline", run_id=self.run_id, scenario=self.scenario.id)

    def _mark_on_event(self, event: Event) -> None:
        """T0 and T1 into the common workload's marks, at the moment they happened."""
        if self.attached is not None and event.kind in ("t0", "t1") and event.source in ("injector", "orchestrator"):
            self.attached.mark(event.kind, run_id=self.run_id, scenario=self.scenario.id, t_wall=marker_time(event))

    async def _p_baseline(self) -> dict[str, Any]:
        assert self.stream and self.workload
        self.write_prober = WriteProber(self.adapter, self.stream)
        self.write_prober.start()
        self.read_prober = ReadProber(self.adapter, self.node.db, self.stream)
        self.read_prober.start()
        self.log_tailer = LogTailer(self.node, self.stream)
        self.log_tailer.start()
        self.activity_samplers = [DbActivitySampler(self.adapter, self.stream), HostStatsSampler(self.node, self.stream),
                                  ServiceLoadSampler(self.node, self.stream)]
        for sampler in self.activity_samplers:
            sampler.start()
        if self.safety.standing_aborts():
            self.disk_prober = DiskUsageProber(self.node, self.stream)
            self.disk_prober.start()
        else:
            self.disclosures.append("No standing abort condition is configured for this environment "
                                    "(safety.max_data_fs_used_pct): nothing stops the run if the data filesystem fills.")
        self.fault_samplers = self.fault_behaviour.samplers()
        for sampler in self.fault_samplers:
            sampler.start()
        self.windows_ns["load_start"] = time.monotonic_ns()
        await self.workload.start()
        self.abort_task = asyncio.create_task(self._abort_monitor(), name="abort-monitor")
        # Warm-up ends on evidence -- every declared worker connected and offering load -- and
        # then one full sample period settles, so the window opens on a running workload rather
        # than after a guessed delay.
        await self.workload.wait_until_ready()
        if self.attached is not None:
            # e.g. after init restarted the database for server settings: the baseline opens on a
            # workload that has settled again, not on its reconnects (bounded by the phase)
            self.facts["settled_before_baseline_s"] = await self.attached.wait_until_settled()
        await asyncio.sleep(WORKLOAD_RAMP_S)
        warmup_s = 0.0 if self.attached is not None else self.scenario.steady_state.warmup_s
        if self.attached is not None:
            # the common workload warmed up once at its start and has run since
            self.facts["common_workload_warmup_s"] = self.attached.info.get("warmup_s")
        if warmup_s:
            # the load runs, unmeasured, until caches have filled and the workload has settled
            self.stream.emit("orchestrator", "warmup", seconds=warmup_s)
            await asyncio.sleep(warmup_s)
            self.facts["warmup_s"] = warmup_s
        if self.attached is not None:
            await self._await_back_to_normal()
        return await self._measure_baseline()

    async def _measure_baseline(self) -> dict[str, Any]:
        """The baseline window itself, and what is derived from it (its own SLO check, and the
        background flags against the calibration). Measured once more by pre_fault when the first
        one was not normal against the calibration."""
        assert self.stream and self.workload
        self.windows_ns["baseline_start"] = time.monotonic_ns()
        self.workload.begin_window()
        await self.fault_behaviour.baseline_started()
        await asyncio.sleep(self.scenario.steady_state.duration_s)
        self.baseline = self.workload.end_window()
        self.windows_ns["baseline_end"] = time.monotonic_ns()
        await self.fault_behaviour.baseline_ended()
        self.stream.emit("orchestrator", "baseline", **asdict(self.baseline))
        tps_fraction = self.fault_behaviour.slo_tps_fraction()
        tps_window_s = self.fault_behaviour.slo_tps_window_s()
        check = baseline_slo_check(self.stream.events(), self.workload.window_t0_ns, time.monotonic_ns(),
                                   Baseline(self.baseline.tps, self.baseline.p99_ms or 0.0), tps_fraction,
                                   tps_window_s=tps_window_s)
        self.facts["baseline_slo_check"] = asdict(check) | {"compliant_fraction": check.compliant_fraction}
        self._baseline_background()
        if not check.sustained_window_found:
            fraction = rto_decomposer.SLO_TPS_FRACTION if tps_fraction is None else tps_fraction
            self.disclosures.append(
                f"The undisturbed baseline never held the SLO definition (>= {fraction:.0%} TPS"
                f"{f' over {tps_window_s:g} s' if tps_window_s else ''}, p99 <= 1.5x, "
                f"{rto_decomposer.SLO_SUSTAIN_S:.0f} s straight) -- {check.compliant} of {check.samples} seconds compliant -- "
                f"so time-to-SLO after the fault cannot be measured on this target and is reported as not measured.")
        return asdict(self.baseline)

    async def _p_pre_fault(self) -> dict[str, Any]:
        assert self.baseline is not None
        ss = self.scenario.steady_state
        tps_min = self._tps_min()
        checks: dict[str, Any] = {f"tps >= {tps_min:g}": self.baseline.tps >= tps_min}
        cal_problems: list[str] = []
        if self.calibration is None:
            checks[f"p99_ms <= {ss.p99_latency_ms_max}"] = (self.baseline.p99_ms is not None
                                                           and self.baseline.p99_ms <= ss.p99_latency_ms_max)
        else:
            # the calibrated normal replaces the scenario file's own p99 limit; the rate floor stays
            result = self._calibration_check("baseline")
            if result["outcome"] != "normal":
                # never judged on a baseline that is not normal: wait until normal, measure once more
                self.facts["baseline_not_normal_first"] = {"check": result, "baseline": asdict(self.baseline)}
                self.disclosures.append("The first baseline was not normal against the calibration ("
                                        + "; ".join(result["problems"]) + "): waited until the workload was inside the "
                                        "edge of normal again and measured it once more.")
                self._extend_phase(INSIDE_EDGE_WAIT_S + BACK_TO_NORMAL_WAIT_S + float(ss.duration_s) + recovered.WINDOW_S,
                                   "the baseline was not normal: wait until normal, then measure it once more")
                await self._await_inside_edge()
                await self._await_back_to_normal()
                await self._measure_baseline()
                checks[f"tps >= {tps_min:g}"] = self.baseline.tps >= tps_min
                result = self._calibration_check("baseline, measured again")
            self.facts["baseline_vs_calibration"] = result
            cal_problems = result["problems"]
            checks[f"baseline normal against the calibration {self.calibration['id']}"] = result["outcome"] == "normal"
        if ss.replication_lag_s_max is not None:
            if self.node.role != "standalone":
                raise NotImplementedError("replication lag steady-state check arrives with the Tier-2 probes")
            checks[f"replication_lag_s <= {ss.replication_lag_s_max}"] = "not_applicable (standalone)"
        failed = [k for k, v in checks.items() if v is False]
        if failed:
            # name the likely limiter: driver-side flush latency vs database latency
            jp99 = self.baseline.journal_p99_ms
            dp99 = self.baseline.p99_ms   # None when the window committed nothing
            where = "driver journal flush" if jp99 is not None and dp99 is not None and jp99 > dp99 else "target database"
            raise PhaseAbort(
                f"steady state did not hold (tps={self.baseline.tps:.1f}, "
                f"db p99={dp99 if dp99 is None else round(dp99, 1)} ms, "
                f"journal p99={jp99 if jp99 is None else round(jp99, 1)} ms; slower side: {where}): {failed}"
                + (f"; {'; '.join(cal_problems)}" if cal_problems else "")
            )
        detail: dict[str, Any] = {"steady_state": checks}
        if self.options.stop_before_fault:
            detail["injector_preflight"] = "not run (stop_before_fault)"
        else:
            assert self.injector is not None
            detail["injector_preflight"] = await self.injector.preflight(self.node)
            # journalled with the injection, so a revert (possibly by the kill switch after a
            # crash) can restore what preflight observed rather than guess at it
            self.facts["injector_preflight"] = detail["injector_preflight"]
        return detail

    def _tps_min(self) -> float:
        """The steady-state TPS floor. Attached, the scenario's floor keeps its share of the rate it
        was written for (45 of 60 TPS = 75%) and applies it to the running workload's rate."""
        ss, wanted = self.scenario.steady_state, self.scenario.workload.rate_tps
        rate = self.attached.rate_tps if self.attached is not None else None
        if rate is None or not wanted:
            return ss.tps_min
        floor = round(ss.tps_min / wanted * rate, 2)
        self.facts["steady_state_tps_min"] = {"declared": ss.tps_min, "for_rate": wanted, "running_rate": rate,
                                              "applied": floor}
        return floor

    async def _p_fault_inject(self) -> dict[str, Any]:
        r = self.scenario.repeat
        if r is None:
            detail = await self._inject_once()
            # a fault the harness holds and then removes itself is held and released in this
            # phase, so T1 (the release) ends it and recovery only watches what follows
            held = await self.fault_behaviour.hold_and_release()
            if held is not None:
                detail["hold"] = held
            return detail
        self.footprints.append(await self._footprint("before cycle 1"))
        detail: dict[str, Any] = {"cycles": []}
        for cycle in range(1, r.cycles + 1):
            one = await self._inject_once(cycle=cycle)
            recovered = await self._await_cycle_recovery(cycle, last=cycle == r.cycles)
            one.update(recovered)
            quick_integrity = await self.adapter.quick_integrity_check()
            if quick_integrity:
                one["quick_integrity"] = quick_integrity
                if quick_integrity.get("checksum_failures", 0) > 0:
                    self.stream.emit("orchestrator", "inter_cycle_corruption", cycle=cycle, **quick_integrity)
            self.footprints.append(await self._footprint(f"after cycle {cycle}"))
            detail["cycles"].append(one)
            self.cycle_details.append(one)
            if cycle < r.cycles:
                # settle, so the next cycle starts from a comparable state rather than from
                # the tail of this recovery
                await asyncio.sleep(r.interval_s)
        return detail

    async def _inject_once(self, cycle: int | None = None) -> dict[str, Any]:
        assert self.injector and self.stream
        # before the ledger intent: a behaviour that refuses here leaves nothing to revert
        await self.fault_behaviour.before_inject()
        section = self.facts["fault_driver"]["section"]
        entry = self.ledger.intent(run_id=self.run_id, env_profile=self.profile.name, fault_type=self.scenario.fault.type,
                                   driver=self.injector.driver_name, node=self.node.name,
                                   detail={"section": section, "cycle": cycle,
                                           "preflight": self.facts.get("injector_preflight", {})})
        # Sampled immediately before the kill: the WAL a crash at this instant leaves to
        # replay. Without it, two cycles' recovery times are only comparable by assumption.
        redo_sample_mono_ns = time.monotonic_ns()
        redo = await self.adapter.redo_distance_bytes()

        missed: list[dict[str, Any]] = []
        for attempt in range(1, MAX_LANDING_ATTEMPTS + 1):
            during_evidence = await self._establish_fault_state()
            try:
                detail = await self.injector.inject(self.node)
                break
            except FaultNotLanded as exc:
                if exc.detail.get("changed_nothing") and attempt < MAX_LANDING_ATTEMPTS:
                    # nothing was touched (the targeted process ended first): look again; a
                    # miss is recorded and never counted as a kill
                    missed.append({"attempt": attempt, "error": str(exc), **exc.detail})
                    self.stream.emit("injector", "not_landed", cycle=cycle, attempt=attempt, error=str(exc))
                    continue
                # the ledger entry stays outstanding: whatever the attempt half-opened is still
                # undone by cleanup's revert (or the kill switch)
                if self.fault_behaviour.fact_key:
                    self.facts[self.fault_behaviour.fact_key] = exc.detail
                if missed:
                    self.facts["missed_attempts"] = missed + [{"attempt": attempt, "error": str(exc), **exc.detail}]
                raise PhaseAbort(f"{self.scenario.fault.type} fault did not land"
                                 f"{f' after {attempt} attempts' if missed else ''}: {exc}") from None
            finally:
                self.injector.aim_at(None)
        if missed:
            detail["missed_attempts"] = missed
        sampling_delay_ms = round(((detail.get("t0_mono_ns") or time.monotonic_ns()) - redo_sample_mono_ns) / 1e6, 2)
        t0 = detail.pop("t0_mono_ns", None) or time.monotonic_ns()
        self.t0_ns = t0 if self.t0_ns is None else self.t0_ns   # T0 of the run is the first fault
        self.cycle_t0s.append(t0)
        detail.update(during_evidence)
        self.ledger.transition(entry, "applied", inject=detail, cycle=cycle)
        self._inject_detail = detail
        self.stream.emit("injector", "t0", fault=self.scenario.fault.type, node=self.node.name,
                         t0_mono_ns=t0, cycle=cycle, redo_sampling_delay_ms=sampling_delay_ms, **detail)
        self.stream.sync()
        self.facts["injection_id"] = entry.injection_id
        if self.fault_behaviour.fact_key:
            self.facts[self.fault_behaviour.fact_key] = detail
        self._cycle_entries[cycle] = entry
        self.redo_at_t0.append(redo)
        await self.fault_behaviour.after_inject(detail)
        if self.during_behaviour is not None:
            await self.during_behaviour.after_inject(detail)

        return {"cycle": cycle, "t0_mono_ns": t0, "redo_distance_bytes": redo,
                "redo_sampling_delay_ms": sampling_delay_ms, **detail}

    def _slo_t0(self) -> int:
        """The moment time-to-SLO is measured from: the last cycle's fault for a repeated
        scenario, T1 for a fault the harness held and released, otherwise T0."""
        assert self.t0_ns is not None
        if self.scenario.repeat:
            return self.cycle_t0s[-1]
        if self.fault_behaviour.slo_clock_from_t1() and self.t1_ns is not None:
            return self.t1_ns
        return self.t0_ns

    async def _establish_fault_state(self) -> dict[str, Any]:
        """Bring the target into the state the catalog says the fault must land inside
        (`fault.during`). Returns the operation's evidence, recorded with the injection."""
        if self.during_behaviour is None:
            return {}
        return await self.during_behaviour.establish()

    async def _await_cycle_recovery(self, cycle: int, last: bool = False) -> dict[str, Any]:
        """Wait for this cycle's service to come back, on the evidence of the write probe --
        never on a timer. The ledger entry is cleared only once a write has succeeded, so a
        cycle that never recovers stays outstanding for the kill switch.

        The LAST cycle's entry is deliberately left outstanding, exactly as a single-fault run
        leaves its one entry: cleanup's revert is what confirms the service is running and
        clears the service manager's failure counters after all those kills. Without it, ten
        restarts' worth of residue would be left for whoever runs next."""
        assert self.stream is not None
        t0 = self.cycle_t0s[-1]
        deadline = time.monotonic() + self.profile.phase_timeouts_s["fault_inject"]
        while time.monotonic() < deadline:
            r = write_recovery([e for e in self.stream.events() if e.t_mono_ns > t0], t0)
            if r.outage_observed and r.first_write_s is not None:
                entry = self._cycle_entries.get(cycle)
                if entry is not None and not last:
                    self.ledger.transition(entry, "reverted", by="unattended restart",
                                           confirmed_by="write probe", recovery_s=r.first_write_s)
                self.stream.emit("orchestrator", "cycle_recovered", cycle=cycle, recovery_s=r.first_write_s)
                return {"recovery_s": r.first_write_s}
            await asyncio.sleep(RECOVERY_POLL_S)
        self.stream.emit("orchestrator", "cycle_not_recovered", cycle=cycle)
        raise PhaseAbort(f"cycle {cycle}: service did not accept a write again within "
                         f"{self.profile.phase_timeouts_s['fault_inject']} s")

    async def _footprint(self, when: str) -> dict[str, Any]:
        try:
            sample = await self.adapter.storage_footprint()
        except Exception as exc:  # noqa: BLE001 -- recorded; bloat then counts as not measured
            self.facts.setdefault("footprint_errors", []).append(f"{when}: {type(exc).__name__}: {exc}")
            return {}
        sample["when"] = when
        assert self.stream is not None
        self.stream.emit("orchestrator", "footprint", **sample)
        return sample

    async def _p_recovery(self) -> dict[str, Any]:
        """The fault behaviour sets T1, the moment recovery may begin (Arch §7.2): the fault
        itself for a service that recovers unattended, power restored after a power cut, the
        release for a held fault. Then watch until service returns to SLO or the bound -- or,
        for a fault whose recovery is the engine's own doing, observe for a fixed soak."""
        assert self.injector and self.stream and self.baseline and self.t0_ns is not None
        detail = await self.fault_behaviour.begin_recovery()

        baseline = self._recovery_baseline()
        slo_t0 = self._slo_t0()
        self.facts["slo_t0_mono_ns"] = slo_t0
        # the fault may watch longer than the profile's bound (FaultBehaviour.phase_extension_s);
        # the phase's own timeout is extended by the same amount
        extension_s = self.fault_behaviour.phase_extension_s("recovery")
        deadline = (time.monotonic() + self.profile.phase_timeouts_s["recovery"] + extension_s
                    - RECOVERY_EXIT_MARGIN_S)

        bound_s = float(self.profile.phase_timeouts_s.get("recovery", 900.0)) + extension_s
        soak_s = self.fault_behaviour.recovery_soak_s(max(1.0, bound_s - RECOVERY_EXIT_MARGIN_S))
        if soak_s is not None:
            start_mono = time.monotonic()
            while (time.monotonic() - start_mono) < soak_s and time.monotonic() < deadline:
                # SLO polling kept only as telemetry, never as the early exit condition of a soak
                d = decompose(self.stream.events(), slo_t0, baseline, clustered=False,
                              detection_patterns=self.adapter.fault_detection_log_patterns(),
                              recovery_patterns=self.adapter.recovery_start_log_patterns(),
                              expect_outage=False,
                              slo_tps_fraction=self.fault_behaviour.slo_tps_fraction(),
                          slo_tps_window_s=self.fault_behaviour.slo_tps_window_s())
                if d.rto_to_slo_s is not None:
                    detail["slo_reached_s"] = d.rto_to_slo_s
                await asyncio.sleep(RECOVERY_POLL_S)

            if detail.get("slo_reached_s") is None:
                detail["slo_reached_s"] = None
                detail["note"] = "service did not return to SLO within the soak hold"
                self.facts["slo_watched_s"] = round((time.monotonic_ns() - slo_t0) / 1e9, 1)
            return detail

        # When the undisturbed baseline could not hold the SLO itself, a return to SLO can never
        # be seen -- waiting for one only runs out the bound. The phase still observes as long as
        # the measurable path guarantees: until the service accepts writes again, then one full
        # sustain period, so failures and dropped connections after the fault are still counted.
        slo_measurable = (self.facts.get("baseline_slo_check") or {}).get("sustained_window_found", True)
        while time.monotonic() < deadline:
            d = decompose(self.stream.events(), slo_t0, baseline, clustered=False,
                          detection_patterns=self.adapter.fault_detection_log_patterns(),
                          recovery_patterns=self.adapter.recovery_start_log_patterns(),
                          expect_outage=self.fault_behaviour.expects_outage,
                          slo_tps_fraction=self.fault_behaviour.slo_tps_fraction(),
                          slo_tps_window_s=self.fault_behaviour.slo_tps_window_s())
            if d.rto_to_slo_s is not None:
                detail["slo_reached_s"] = d.rto_to_slo_s
                return detail
            back_s = d.rto_first_write_s
            since_s = (time.monotonic_ns() - slo_t0) / 1e9
            if (not slo_measurable and isinstance(back_s, (int, float))
                    and since_s >= back_s + rto_decomposer.SLO_SUSTAIN_S):
                detail.update(slo_reached_s=None, observed_after_return_s=round(since_s - back_s, 1),
                              note="time back to SLO cannot be measured on this target (see baseline); "
                                   "recovery observed until writes returned plus one sustain period")
                return detail
            await asyncio.sleep(RECOVERY_POLL_S)
        detail["slo_reached_s"] = None
        detail["note"] = "service did not return to SLO within the recovery bound"
        self.facts["slo_watched_s"] = round((time.monotonic_ns() - slo_t0) / 1e9, 1)
        bound_s = self.profile.phase_timeouts_s.get("recovery", 900) + extension_s
        self.disclosures.append(f"Recovery limitation: {detail['note']} ({bound_s}s timeout)")
        return detail

    async def _p_validate(self) -> dict[str, Any]:
        assert self.stream and self.baseline and self.t0_ns is not None
        await self.fault_behaviour.before_validate()
        await self._stop_load()
        if self._workload_failure:
            # the load generator is the measuring instrument; its evidence is incomplete
            raise PhaseAbort(f"workload driver failed: {self._workload_failure}")
        events = self.stream.events()
        m: dict[str, Any] = {}
        if self.safety.standing_aborts() and not any(e.kind == "disk_usage" for e in events):
            self.disclosures.append("The standing disk abort never received a reading from the target, so it "
                                    "could not have stopped this run (see disk_usage_unavailable events).")
        log_failures = [e for e in events if e.source == "log_tailer" and e.kind == "unavailable"]
        if log_failures and not any(e.kind == "log_line" for e in events):
            reason = next((e.data.get("error") for e in log_failures if e.data.get("error")), None)
            self.disclosures.append("The database log could not be read during this run"
                                    + (f" ({reason})" if reason else "")
                                    + ": times taken from the log (detection, recovery start) are not measured "
                                      "for that reason, not because the engine wrote nothing.")

        expect_outage = self.fault_behaviour.expects_outage
        slo_t0 = self._slo_t0()
        self.facts["slo_t0_mono_ns"] = slo_t0
        d = decompose(events, slo_t0, self._recovery_baseline(),
                      clustered=False, detection_patterns=self.adapter.fault_detection_log_patterns(),
                      recovery_patterns=self.adapter.recovery_start_log_patterns(),
                      expect_outage=expect_outage,
                      slo_tps_fraction=self.fault_behaviour.slo_tps_fraction(),
                          slo_tps_window_s=self.fault_behaviour.slo_tps_window_s())
        m.update(d.as_measured())
        self.facts["outage_observed"] = d.outage_observed
        if not (self.facts.get("baseline_slo_check") or {}).get("sustained_window_found", True):
            why = ("the undisturbed baseline never held the SLO for the sustain period, so a return to SLO "
                   "after the fault cannot be told apart from the stalls the target always has")
            for name in ("rto_to_slo_s", "t_warm_s"):
                m[name] = NOT_MEASURED
                self.not_measured[name] = why
        # no return to SLO seen in the watch: NOT_MEASURED with the reason, never None (a rule on
        # None crashed as ERROR) and never a number standing in for a time that was not seen
        self.not_measured.update(rto_decomposer.not_back_in_time(m, self.facts.get("slo_watched_s")))
        if d.outage_observed and d.rto_first_write_s is None:
            # the probes saw the outage start and never saw it end
            why = ("service did not accept a write again before the recovery bound expired -- "
                   "as far as the harness could see it was still down when measurement stopped")
            m["rto_first_write_s"] = m["t_reconnect_s"] = NOT_MEASURED
            self.not_measured["rto_first_write_s"] = self.not_measured["t_reconnect_s"] = why
            self.facts["rto_note"] = why
        if expect_outage and not d.outage_observed:
            why = ("the write probes never saw this fault interrupt service: the outage was shorter "
                   "than the probe interval, or the fault did not take effect")
            self.facts["rto_note"] = why
            self.not_measured["rto_first_write_s"] = why
            self.not_measured["t_reconnect_s"] = why   # the same value under the Framework's name
        if d.components.get("mttd_s") is NOT_MEASURED:
            self.not_measured["mttd_s"] = (
                "no line in the engine's log after the fault showed that it noticed the fault (a "
                "killed process cannot write one). A recovery-start line, when there is one, is "
                "reported separately as recovery_started_s: a restart time, not a detection time")
        if d.components.get("recovery_started_s") is NOT_MEASURED:
            self.not_measured["recovery_started_s"] = (
                "no recovery-start line from this engine reached the harness during the run")
        # Client-visible disturbance after the fault (Framework §10.7 NL-M-07).
        after = [e for e in events if e.kind == "sample" and e.source == "workload" and e.t_mono_ns > self.t0_ns]
        m["failed_transactions"] = sum(e.data.get("errors", 0) for e in after)
        m["dropped_connections"] = sum(e.data.get("drops", 0) for e in after)
        m["connect_failures"] = sum(e.data.get("connect_failures", 0) for e in after)
        # planned starts never made (the database stuck or down): only workloads that plan their
        # starts report them (the TPC-C engine); reported, not a failure -- failed_transactions
        # keeps its meaning (transactions the database refused)
        if any("missed" in e.data for e in after):
            m["missed_transactions"] = sum(e.data.get("missed", 0) for e in after)
        self.facts["slo_window_end_s"] = d.slo_window_end_s
        # Framework §10.1: the database starts unattended -- a successful write started after
        # T1, with no harness action on the database. For a fault that must cause an outage,
        # that write must also come after the outage was observed.
        recovered = self.t1_ns is not None and first_write_after(events, self.t1_ns) is not None
        if expect_outage:
            recovered = recovered and isinstance(d.rto_first_write_s, (int, float))
        m["starts_unattended"] = recovered

        self.fault_behaviour.measure_client_impact(m)

        if "fault_confirmed" in self.scenario.measure:
            # independent evidence the fault took effect, beyond the injection call returning
            entry_detail = {"preflight": self.facts.get("injector_preflight", {}),
                            "inject": self._inject_detail}
            try:
                confirmation = await self.injector.confirm(self.node, entry_detail)
            except Exception as exc:  # noqa: BLE001 -- recorded; the measure is then not taken
                confirmation = {"fault_confirmed": None, "note": f"{type(exc).__name__}: {exc}"}
            self.facts["fault_confirmation"] = confirmation
            if isinstance(confirmation.get("fault_confirmed"), bool):
                m["fault_confirmed"] = confirmation["fault_confirmed"]
            else:
                m["fault_confirmed"] = NOT_MEASURED
                self.not_measured["fault_confirmed"] = confirmation.get("note", "the driver could not confirm the fault")

        if self.scenario.repeat is not None:
            repeated = repeated_fault_measures(
                events, self.cycle_t0s, self.cycle_details, self.redo_at_t0, self.footprints,
                self.facts.get("footprint_errors", []), expect_outage=expect_outage,
                evidence_keys=self.fault_behaviour.cycle_evidence_keys)
            m.update(repeated.measured)
            self.facts.update(repeated.facts)
            self.not_measured.update(repeated.not_measured)

        journal_problem: str | None = None
        workload_end: dict[str, Any] | None = None
        if self.attached is not None:
            journal_problem, workload_end = await self._attached_end_checks(m)
        else:
            t = self._validate_step("lost-commit check: the database's markers compared with the journals")
            try:
                db_uuids = await self.adapter.marker_ids()
                self.facts["markers_db_file"] = write_db_markers(self.run_dir, db_uuids)
                diff, torn = diff_from_journals(self.run_dir, db_uuids)
                self.facts["markers"] = {
                    "written": diff.written, "acked": diff.acked, "in_db": diff.in_db, "lost": sorted(diff.lost),
                    "indeterminate": len(diff.indeterminate), "indeterminate_committed": len(diff.indeterminate_committed),
                    "rolled_back": len(diff.rolled_back), "rolled_back_kept": sorted(diff.rolled_back_kept),
                    "phantom": sorted(diff.phantom), "unjournalled_ack": sorted(diff.unjournalled_ack), "torn_journal_lines": torn,
                }
                if diff.unjournalled_ack or torn:
                    # The RPO arithmetic is only as good as the journals; if they disagree with
                    # themselves there is no RPO figure to evaluate.
                    journal_problem = (f"marker journals inconsistent (unjournalled acks {len(diff.unjournalled_ack)}, "
                                       f"torn lines {torn}); RPO cannot be evaluated")
                else:
                    m["rpo_txn"] = diff.rpo_txn
                    m["indeterminate_txn"] = len(diff.indeterminate)
                self._validate_step("lost-commit check done", since=t)
            except Exception as exc:  # noqa: BLE001 -- recorded; the measure then counts as missing
                self.facts["markers_error"] = f"{type(exc).__name__}: {exc}"
                self._validate_step(f"lost-commit check failed: {type(exc).__name__}: {exc}"[:300])

        await self.fault_behaviour.before_integrity_check()

        integrity_limit_s = self.profile.phase_timeouts_s["validate"] / 2
        t = self._validate_step(f"integrity check started on the whole database (at most {integrity_limit_s:.0f} s)")
        try:
            integrity = await self.adapter.integrity_check(timeout_s=integrity_limit_s)
            self._validate_step("integrity check done: " + ", ".join(
                f"{'not known' if n is None else n} {what}" for what, n in
                (("structural errors", integrity.structural_errors),
                 ("checksum failures", integrity.checksum_failures))), since=t)
            raw = (integrity.raw_output or "").strip()
            (self.run_dir / INTEGRITY_FILE).write_text(f"{raw}\n" if raw else "pg_amcheck run clean (exit 0)\n")
            # A capability the engine lacks is NOT_APPLICABLE, never zero: a criterion that
            # depends on it then fails rather than passing on a measurement nobody took.
            structural = (integrity.structural_errors
                          if self.adapter.has(Capability.STRUCTURAL_INTEGRITY_CHECK) else NOT_APPLICABLE)
            m["structural_integrity_errors"] = structural
            m["amcheck_errors"] = structural   # the Framework's PostgreSQL wording, same value
            # what the check covered -- command, databases, relations left out -- so "clean" can be
            # verified from the evidence rather than taken from the disclosure
            self.facts["integrity_check"] = dict(integrity.detail)
            self.facts["checksum_failures"] = integrity.checksum_failures
            markers = self.facts.get("markers")
            phantom = (markers.get("phantom_count", len(markers.get("phantom", []))) if markers is not None
                       else None)
            # corruption: structural findings + page checksum failures + rows nobody wrote. A
            # part the engine cannot answer for is NOT a zero -- the total is then not measured,
            # and any criterion over it fails rather than passing on a sum nobody could take.
            parts = {"structural_integrity": integrity.structural_errors,
                     "page_checksum_failures": integrity.checksum_failures,
                     "phantom_markers": phantom}
            self.facts["corruption_parts"] = parts
            unknown = sorted(k for k, v in parts.items() if v is None)
            if unknown:
                m["corruption_count"] = NOT_MEASURED
                self.not_measured["corruption_count"] = (
                    f"this engine produced no value for {', '.join(unknown)}, so the parts cannot be summed")
            else:
                m["corruption_count"] = sum(parts.values())
        except Exception as exc:  # noqa: BLE001 -- recorded; the measure then counts as missing
            self.facts["integrity_error"] = f"{type(exc).__name__}: {exc}"
            self._validate_step(f"integrity check failed: {type(exc).__name__}: {exc}"[:300], since=t)

        # Transaction history checked by Elle (Arch §10.3, §17). Only a list-append history
        # with real reads is checkable; a run without one records no Elle result at all.
        if self.scenario.workload.history == "list_append":
            t = self._validate_step("Elle check of the transaction history started")
            elle = ElleChecker.check(self.run_dir / HISTORY_FILE, self.run_dir / ELLE_DIR)
            self._validate_step("Elle check done", since=t)
            self.facts["elle"] = {k: v for k, v in asdict(elle).items() if k != "raw_output"}
            (self.run_dir / ELLE_DIR).mkdir(exist_ok=True)
            (self.run_dir / ELLE_DIR / "elle-cli.out").write_text(elle.raw_output + "\n")
            if elle.anomalies_count is None:
                m["elle_anomalies_count"] = NOT_MEASURED
                self.not_measured["elle_anomalies_count"] = elle.error or "Elle reached no verdict"
            else:
                m["elle_anomalies_count"] = elle.anomalies_count

        fault_not_landed: str | None = None
        if self.during_behaviour is not None:
            during_measures, fault_not_landed = await self.during_behaviour.verify(events)
            m.update(during_measures)

        t = self._validate_step("the fault's own measures")
        m.update(await self.fault_behaviour.measure(events))
        self._validate_step("the fault's own measures done", since=t)
        # The workload profile's own checks after the fault (TPC-C: partial commits, rolled-back
        # transactions kept, consistency rules). A check it could not run is NOT_MEASURED, with why.
        if workload_end is not None:
            # attached: the TPC-C checks ran with the journal check (run_end_checks) on this span
            measures = {k: v for k, v in workload_end.items() if k in TPCC_END_MEASURES}
            workload_facts = workload_end.get("tpcc_facts") or {}
            workload_reasons = dict(workload_end.get("_not_measured") or {})
        else:
            t = self._validate_step("the workload's checks (TPC-C: partial commits, consistency rules)")
            measures, workload_facts, workload_reasons = split_checks(
                await self.workload_hooks.consistency_checks(self.adapter, self.run_dir))
            self._validate_step("the workload's checks done", since=t)
        m.update(measures)
        for name, why in workload_reasons.items():
            m[name] = NOT_MEASURED
            self.not_measured[name] = why
        if workload_facts:
            self.facts["workload_checks"] = workload_facts
        m.update(await self._settings_unchanged())

        # Anything the scenario declared but the harness could not produce stays absent, and
        # the evaluator fails any predicate that needs it (never a default pass).
        self.facts["declared_not_produced"] = sorted(set(self.scenario.measure) - set(m))
        self.measured = m
        if journal_problem:
            # integrity output was still collected above, as evidence; no verdict is issued
            raise PhaseAbort(journal_problem)
        if fault_not_landed:
            # a statement about the run, not the database: no verdict is issued
            raise PhaseAbort(fault_not_landed)
        self.facts["not_measured"] = dict(self.not_measured)
        self.verdict = threshold_eval.evaluate(self.scenario.accept, m, self.not_measured)
        return {"verdict": "pass" if self.verdict.passed else "fail"}

    async def _apply_server_settings(self) -> None:
        """The cluster-level settings the scenario declares (catalog server_settings): planned
        read-only, journalled in the ledger BEFORE anything changes, then written to the
        server's configuration file and applied by a restart (OsSshServerSettingsDriver).
        Restored by cleanup's revert -- or by the kill switch after a crash -- like an injection.
        A value already in effect is left alone; nothing is changed at all if none differs."""
        try:
            wanted = run_server_settings(self.scenario, self.adapter)
        except (ValueError, RuntimeError, NotImplementedError) as exc:
            raise PhaseAbort(f"server_settings cannot be applied: {exc}") from None
        if not wanted:
            return
        driver = OsSshServerSettingsDriver(self.profile)
        driver.use_adapter(self.adapter)
        try:
            plan = await driver.plan(self.node, wanted)
        except (ServerSettingsRefused, NotImplementedError) as exc:
            raise PhaseAbort(f"server_settings cannot be applied: {exc}") from None
        self.facts["server_settings"] = {"plan": plan}
        if plan["unchanged"]:
            self.disclosures.append(
                "Server settings already in effect, left unchanged: "
                + ", ".join(f"{k}={v}" for k, v in sorted(plan["unchanged"].items())))
        if not plan["changes"]:
            return
        if plan.get("apply", "restart") == "restart":
            # a restart, and the wait until the server accepts connections again
            self._extend_phase(SERVER_SETTINGS_EXTENSION_S, "server settings: restart to apply them")
        entry = self.ledger.intent(run_id=self.run_id, env_profile=self.profile.name, fault_type=SERVER_SETTINGS,
                                   driver=driver.driver_name, node=self.node.name,
                                   detail={"section": DEFAULT_DRIVER_SECTION, **driver.prepare(plan, self.run_id)})
        # a failure here leaves the entry outstanding: cleanup's revert removes what was written
        detail = await driver.inject(self.node)
        self.ledger.transition(entry, "applied", **{"apply": detail})
        self.facts["server_settings"]["applied"] = detail
        restarted = detail.get("applied_by", "restart") == "restart"
        if restarted:
            self._restart_wall = time.time()
        how = ("the service was restarted before the baseline, as a setting needs one" if restarted
               else "applied by a configuration reload, without a restart")
        self.disclosures.append(
            f"Server settings changed for this run in {plan['config_file']} ({how}; the file and values are "
            "restored after the run, the same way): "
            + ", ".join(f"{k} {c['from']} -> {c['to']}" for k, c in sorted(plan["changes"].items())))

    async def _load_calibration(self) -> None:
        """Attached: the calibrated normal (execution/workload/calibration.py) every check of this run
        compares with -- the wait before the baseline, the baseline itself and the back-to-normal
        verdict. Refused, before anything is changed on the target, when no calibration fits this
        database state or it does not serve this scenario's baseline length: a check is never
        replaced by a weaker one (constitution II, III). A run driving its own workload is not
        calibrated (calibrations describe the common workload) and says so."""
        if self.attached is None:
            self.disclosures.append("Not checked against a calibration of normal: this run drives its own workload "
                                    "(calibrations describe the common workload, specs/011-calibrated-normal).")
            return
        try:
            run_settings = calibration.run_settings_of(run_server_settings(self.scenario, self.adapter))
        except (ValueError, RuntimeError, NotImplementedError) as exc:
            raise PhaseAbort(f"server_settings cannot be applied: {exc}") from None
        current = await calibration.current_fingerprint(self.adapter, self.node, self.attached.used, run_settings)
        store = calibration.CalibrationStore(self.profile.driver_host.run_dir)
        record = store.usable(current)
        workload_label = f"workloads/<the common workload's settings file, id {self.attached.info.get('id')!r}>"
        if record is None:
            latest = store.latest_for(current)
            if latest is None:
                why = "none was taken for this database state" + (
                    f" with {', '.join(f'{k}={v}' for k, v in run_settings.items())}" if run_settings else "")
            else:
                f = calibration.fit(latest, current)
                why = f"{latest['id']} no longer fits: " + "; ".join(f["unexpected"] + f["expected"] + f["backlog"])
            raise PhaseAbort(calibration.missing_message(self.profile.name, workload_label, why))
        window_s = float(self.scenario.steady_state.duration_s)
        if calibration.normal_for(record, window_s) is None:
            raise PhaseAbort(f"the calibration {record['id']} does not serve this scenario's {window_s:g} s baseline "
                             f"(it serves {', '.join(sorted(record.get('normal') or {}, key=float))} s); calibrate "
                             "for longer so it holds at least "
                             f"{calibration.MIN_SEPARATE_WINDOWS} separate {window_s:g} s windows")
        self.calibration = record
        self.attached.calibration = record
        keep = {k: v for k, v in (record.get("normal") or {}).items() if float(k) in (recovered.WINDOW_S, window_s)}
        self.facts["calibration"] = {"id": record["id"], "status": record.get("status"), "span_wall": record.get("span_wall"),
                                     "static_hash": (record.get("fingerprint") or {}).get("static_hash"),
                                     "run_settings": run_settings, "normal": keep,
                                     "current": {"database_bytes": current.get("database_bytes"),
                                                 "dead_share": current.get("dead_share")},
                                     "loaded_bytes": calibration.loaded_bytes(record)}
        limit = self.scenario.max_data_growth_pct
        if limit is not None:
            # the scenario's lines hold only on data of the size they were set on: never judged on more
            growth = calibration.data_growth(record, current.get("database_bytes"), limit)
            self.facts["data_growth_at_start"] = ({k: v for k, v in growth.items() if k != "why"}
                                                  | {"max_pct": limit, "allowed": self.options.allow_data_growth})
            if self.options.allow_data_growth:
                self.disclosures.append(
                    f"Run on grown data on purpose (--allow-data-growth): the data was {growth['growth_pct']}% above "
                    f"the loaded size at the start; this scenario's lines were set on data at most {limit:g}% above "
                    "it, so this run shows how the result changes with the data's size -- not a verdict on them.")
            elif not growth["ok"]:
                raise PhaseAbort(f"{self.scenario.id} runs only on data at most {limit:g}% above the loaded size: "
                                 f"{growth['why']}; reload the data first (a common-workload session reloads it "
                                 "before this scenario when it started the workload)")
        n = keep.get(f"{window_s:g}") or {}
        self.disclosures.append(
            f"Judged against the calibration {record['id']} ({record.get('status')}): normal for {window_s:g} s windows "
            f"is p99 up to {n.get('high_normal_p99_ms')} ms (high-normal) and at least {n.get('low_normal_tps')} TPS "
            f"(low-normal). The baseline must lie inside that edge of normal ({calibration.BASELINE_RULE}); "
            f"the wait before it and back to normal use the {calibration.CITATION}.")

    async def _await_inside_edge(self, wait_s: float = INSIDE_EDGE_WAIT_S, poll_s: float = BACK_TO_NORMAL_POLL_S) -> None:
        """After a baseline that was not normal: wait until the workload's own last window of the
        baseline's length lies inside the calibrated edge of normal (the rule the baseline itself
        must meet), so the baseline is measured again on a database that has settled -- e.g. after
        the previous scenario's validate phase -- not straight into the same disturbance. Bounded;
        if it does not settle, the baseline is not measured again and the run stops, never judged.
        Waiting only delays: the measured-again baseline is still checked on its own."""
        assert self.attached is not None and self.calibration is not None and self.stream is not None
        window_s = float(self.scenario.steady_state.duration_s)
        tail = max(1024 * 1024, int(window_s * SAMPLE_BYTES_PER_S))
        t = time.monotonic()
        deadline = t + wait_s
        while True:
            w = calibration.last_window(self.attached.recent_samples(tail_bytes=tail), time.time(), window_s)
            if w["complete"]:
                result = calibration.check_window(self.calibration, window_s, w["p99_ms"], w["tps"],
                                                  "the workload's last window before measuring the baseline again")
            else:
                result = {"outcome": "not_measured", "window_s": window_s, "p99_ms": None, "tps": None,
                          "problems": [f"only {w['seconds']:.0f} s of samples in the last {window_s:g} s"]}
            if result["outcome"] == "normal" or time.monotonic() >= deadline:
                break
            await asyncio.sleep(poll_s)
        waited = round(time.monotonic() - t, 1)
        result = {**result, "waited_s": waited}
        self.facts["inside_edge_before_measuring_again"] = result
        self.stream.emit("orchestrator", "inside_edge_check", **result)
        if result["outcome"] != "normal":
            raise PhaseAbort(f"the workload did not return inside the calibrated edge of normal within {waited:.0f} s, "
                             f"so the baseline was not measured again: {'; '.join(result['problems'])}")
        self.disclosures.append(f"Before measuring the baseline again, waited {waited:.0f} s until the workload's last "
                                f"{window_s:g} s were inside the calibrated edge of normal (p99 {result['p99_ms']} ms, "
                                f"{result['tps']} TPS).")

    def _calibration_check(self, what: str) -> dict[str, Any]:
        assert self.calibration is not None and self.baseline is not None
        return calibration.check_window(self.calibration, float(self.scenario.steady_state.duration_s),
                                        self.baseline.p99_ms, self.baseline.tps, what)

    def _recovery_baseline(self) -> Baseline:
        """What the back-to-normal verdict is judged against: the scenario's own baseline and,
        attached, the calibration too (calibration.effective_baseline: the higher TPS and the lower
        p99), so recovery is never declared at a level clearly worse than real normal."""
        assert self.baseline is not None
        tps, p99 = self.baseline.tps, self.baseline.p99_ms or 0.0
        if self.calibration is None:
            return Baseline(tps, p99)
        eff_tps, eff_p99, how = calibration.effective_baseline(tps, p99, self.calibration,
                                                               float(self.scenario.steady_state.duration_s))
        self.facts["recovery_judged_against"] = how
        return Baseline(eff_tps, eff_p99)

    def _baseline_background(self) -> None:
        """Attached: the background database work (checkpoints, autovacuum) and the load from other
        software inside the baseline window, flagged against what the calibration saw -- recorded and
        flagged only, never a reason to refuse (the threshold for that comes later, from data)."""
        if self.calibration is None or self.stream is None:
            return
        lo, hi = self.windows_ns.get("baseline_start"), self.windows_ns.get("baseline_end")
        inside = [e for e in self.stream.events() if lo is not None and hi is not None and lo <= e.t_mono_ns <= hi]
        activity = [{"t_wall": e.t_wall, **e.data} for e in inside if e.source == "db_activity" and e.kind == "sample"]
        other = [float(e.data["other_pct"]) for e in inside
                 if e.source == "service_load" and e.kind == "sample" and e.data.get("other_pct") is not None]
        seen = calibration.window_background(activity)
        other_p95 = round(calibration.percentile(other, 95.0), 2) if other else None
        flags = calibration.background_flags(self.calibration, float(self.scenario.steady_state.duration_s),
                                             seen, other_p95)
        self.facts["baseline_background"] = {**seen, "other_load_p95_pct": other_p95, "flags": flags}
        # the machine during the baseline, beside the calibration's normal (recorded, not judged)
        host = [e.data for e in inside if e.source == "host_stats" and e.kind == "sample"]
        load = [e.data for e in inside if e.source == "service_load" and e.kind == "sample"]
        self.facts["baseline_machine"] = {"baseline": calibration.machine_summary(host, load),
                                          "calibration": self.calibration.get("machine")}
        for flag in flags:
            self.disclosures.append(f"Baseline flagged (not refused): {flag}.")

    def _settings_set_by_harness(self) -> dict[str, str]:
        """The values the harness itself set for this run (server_settings), as the server
        reports them -- expected in `_settings_unchanged`, not a change by someone else."""
        applied = (self.facts.get("server_settings") or {}).get("applied") or {}
        return {k: v for k, v in (applied.get("after") or {}).items() if v is not None}

    async def _settings_unchanged(self) -> dict[str, Any]:
        """Resilience Testing document, section 2.3, cleanup check: the settings that matter,
        read again after the fault, equal what was recorded at init -- or, for one the scenario's
        server_settings changed, what the harness set. Any other difference is a change made by
        someone or something else during the run."""
        before = self.facts.get("scenario_observed")
        if not before:
            return {}       # this fault records no settings: nothing to compare
        before = {**before, **{k: v for k, v in self._settings_set_by_harness().items() if k in before}}
        try:
            after = await self.fault_behaviour.observe_settings()
            if self.during_behaviour is not None:
                after = {**after, **await self.during_behaviour.observe_settings()}
        except Exception as exc:  # noqa: BLE001 -- recorded; the measure is then not measured
            self.not_measured["settings_unchanged"] = f"the settings could not be read again: {type(exc).__name__}: {exc}"
            return {"settings_unchanged": NOT_MEASURED}
        changed = {k: {"before": v, "after": after.get(k)} for k, v in before.items() if after.get(k) != v}
        self.facts["settings_after"] = after
        if changed:
            self.facts["settings_changed"] = changed
        return {"settings_unchanged": not changed}

    def _summarize_activity(self) -> None:
        """facts["activity"]: database and host activity per phase. Evidence only, never fatal."""
        if self.stream is None:
            return
        try:
            events = self.stream.events()
            now = time.monotonic_ns()
            w = self.windows_ns
            windows: dict[str, tuple[int, int]] = {}
            if "load_start" in w:
                windows["warmup"] = (w["load_start"], w.get("baseline_start", now))
            if "baseline_start" in w:
                windows["baseline"] = (w["baseline_start"], w.get("baseline_end", now))
            if self.t0_ns is not None:
                windows["fault"] = (self.t0_ns, self.t1_ns or now)
            if self.t1_ns is not None:
                windows["recovery"] = (self.t1_ns, now)
            self.facts["activity"] = activity_mod.summarize(events, windows)
        except Exception as exc:  # noqa: BLE001 -- evidence only
            self.facts["activity_error"] = f"{type(exc).__name__}: {exc}"

    async def _p_report(self, results: dict[str, Any]) -> dict[str, Any]:
        path = self._write_results(results)
        return {"results": str(path)}

    def _write_results(self, results: dict[str, Any]) -> Path:
        """results.json and summary.txt, with each registered fault's own summary section."""
        return report_mod.write_results(self.run_dir, results, sections=summary_sections())

    async def _p_cleanup(self) -> dict[str, Any]:
        await self._stop_load()
        if self.log_tailer:
            await self.log_tailer.stop()
        if self.injector is not None:
            await self.injector.disarm()
        # the run's adapter goes with the revert: faults held inside the database are undone on
        # the connections that hold them, not on a fresh adapter that holds nothing
        reverted = await revert_outstanding(self.profile, self.ledger, run_id=self.run_id, adapter=self.adapter)
        if self.during_behaviour is not None:
            # after the revert: the service is confirmed running, so the objects can be dropped
            await self.during_behaviour.cleanup()
        return {"reverted": [(e.injection_id, outcome) for e, outcome in reverted]}

    def _after_cleanup(self, status: str, error: str | None, *,
                       expect_phase_record: bool = True) -> tuple[str, str | None]:
        """A run whose cleanup did not undo its own injections must never report `passed`.

        The verdict says whether the database behaved; it says nothing about whether the
        harness left the target as it found it. Cleanup is bounded and its failures are
        swallowed so that a report is always written -- so the check has to happen here,
        after it, or a stopped service (or a config change still in postgresql.auto.conf)
        would be reported as a pass and go green in CI (Arch §15: the harness must not be
        able to strand a node in a faulted state)."""
        problems: list[str] = []
        record = next((p for p in reversed(self.phases) if p.phase == "cleanup"), None)
        if record is None:
            if expect_phase_record:
                problems.append("cleanup did not run")
        elif record.outcome != "ok":
            problems.append(f"cleanup {record.outcome}: {record.error}")
        try:
            outstanding = [e for e in self.ledger.outstanding() if e.run_id == self.run_id]
        except Exception as exc:  # noqa: BLE001 -- an unreadable ledger is itself a problem
            outstanding = []
            problems.append(f"injection ledger could not be read: {type(exc).__name__}: {exc}")
        if outstanding:
            problems.append("injections not reverted: "
                            + ", ".join(f"{e.fault_type} on {e.node} ({e.state})" for e in outstanding))
        self.facts["cleanup_outstanding"] = [
            {"injection_id": e.injection_id, "fault_type": e.fault_type, "node": e.node, "state": e.state}
            for e in outstanding
        ]
        if not problems:
            return status, error
        message = ("the target may be left in a faulted state -- " + "; ".join(problems)
                   + f". Run: python -m resilience_tests.control.killswitch --env {self.profile.name}")
        self.stream and self.stream.emit("orchestrator", "cleanup_incomplete", detail=message)
        self.facts["cleanup_problem"] = message
        # never a pass; an existing failure/abort keeps its status and carries the note
        if status == "passed":
            return "error", message
        return status, f"{error}; {message}" if error else message

    def _close_stream(self) -> None:
        if self.stream:
            self.stream.emit("orchestrator", "run_end")
            self.stream.close()

    # ------------------------------------------------------------------ helpers

    async def _emergency_cleanup(self) -> None:
        """Interrupted (Ctrl-C / cancellation). Evidence is written BEFORE anything is awaited,
        because a second interrupt can cut this short, and the operator is always told what
        state the target is in -- an interrupted destructive run that says nothing is how a
        faulted node gets left behind at a customer site."""
        note = "harness interrupted"
        try:
            self._write_results(self._results("aborted", note))
        except BaseException as exc:  # noqa: BLE001 -- warn even if the evidence cannot be written
            note = f"{note}; results could not be written: {type(exc).__name__}: {exc}"
        try:
            async with asyncio.timeout(self.profile.phase_timeouts_s["cleanup"]):
                await self._p_cleanup()
        except BaseException as exc:  # noqa: BLE001 -- the ledger still lets the kill switch finish
            note = f"{note}; cleanup did not finish: {type(exc).__name__}: {exc}"
        status, error = self._after_cleanup("aborted", note, expect_phase_record=False)
        try:
            self._write_results(self._results(status, error))
        except BaseException:  # noqa: BLE001
            pass
        self._warn_operator(error or note)
        try:
            self._close_stream()
        except BaseException:  # noqa: BLE001
            pass

    def _warn_operator(self, message: str) -> None:
        """Straight to stderr: an interrupt unwinds as a traceback, and the one thing the
        operator needs -- whether a fault is still applied -- must not be inside it."""
        outstanding = self.facts.get("cleanup_outstanding") or []
        state = ("TARGET MAY BE FAULTED" if outstanding else "no injection left outstanding")
        print(f"\n!! run {self.run_id} interrupted -- {state}\n"
              f"   {message}\n"
              f"   evidence: {self.run_dir}", file=sys.stderr, flush=True)

    async def _stop_load(self) -> None:
        if self.abort_task:
            self.abort_task.cancel()
            await asyncio.gather(self.abort_task, return_exceptions=True)
            self.abort_task = None
        if self.workload:
            await self.workload.stop()
            self._workload_failure = self._workload_failure or self.workload.failure
            self.workload = None
        if self.write_prober:
            await self.write_prober.stop()
            self.write_prober = None
        if self.disk_prober:
            await self.disk_prober.stop()
            self.disk_prober = None
        if self.read_prober:
            await self.read_prober.stop()
            self.read_prober = None
        activity, self.activity_samplers = self.activity_samplers, []
        for sampler in activity:
            await sampler.stop()
        samplers, self.fault_samplers = self.fault_samplers, []
        for sampler in samplers:
            await sampler.stop()
        if self.journals:
            self.journals.close()
            self.journals = None
        if self.history:
            self.history.close()
            self.history = None

    def _signals(self) -> dict[str, Any]:
        """Probe-stream signals for abort conditions. The replication/HA signals come from the
        Tier-2 probers; on a standalone target they do not exist and are marked not applicable.
        The data filesystem's fill level applies to every target: the latest disk reading, or
        NOT_MEASURED until one has arrived (never assumed to be empty)."""
        if self.node.role != "standalone":
            raise NotImplementedError("abort signals for clustered targets arrive with the Tier-2 probes")
        assert self.stream is not None
        disk = next((e for e in reversed(self.stream.events()) if e.kind == "disk_usage"), None)
        return {"replication_lag_s": NOT_APPLICABLE, "secondary_node_unhealthy": NOT_APPLICABLE,
                "data_fs_used_pct": disk.data["used_pct"] if disk is not None else NOT_MEASURED}

    async def _abort_monitor(self) -> None:
        first = True
        while True:
            if self.workload is not None and self.workload.failure:
                self._workload_failure = self.workload.failure
                self._abort_reason = f"workload driver failed: {self.workload.failure}"
                if self._current_phase is not None and not self._current_phase.done():
                    self._current_phase.cancel()
                return
            checks = self.safety.check_abort(self._signals())
            if first:
                self.abort_checks = [asdict(c) | {"t": time.time()} for c in checks]
                first = False
                inert = [c.predicate for c in checks
                         if c.predicate in self.scenario.abort_if and c.outcome == "not_applicable"]
                if inert and len(inert) == len(self.scenario.abort_if):
                    self.disclosures.append(
                        f"None of this scenario's abort conditions apply to a {self.node.role} target "
                        f"({', '.join(inert)}); the run was guarded only by the environment's standing "
                        f"aborts ({', '.join(self.safety.standing_aborts()) or 'none configured'}).")
            fired = [c for c in checks if c.triggered]
            if fired:
                self._abort_reason = f"abort_if triggered: {[c.predicate for c in fired]}"
                self.abort_checks.extend(asdict(c) | {"t": time.time()} for c in fired)
                if self._current_phase is not None and not self._current_phase.done():
                    self._current_phase.cancel()
                return
            await asyncio.sleep(ABORT_POLL_S)

    def _results(self, status: str, error: str | None) -> dict[str, Any]:
        sc = self.scenario
        return {
            "run_id": self.run_id,
            "status": status,
            "error": error,
            "scenario": {
                "id": sc.id,
                "name": sc.name,
                "priority": sc.priority,
                "category": sc.category,
                "measure": list(sc.measure),
                "accept": list(sc.accept),
            },
            "environment": {"profile": self.profile.name, "class": self.profile.env_class,
                            "environment": self.profile.environment, "storage_class": self.profile.storage_class},
            "target": {"node": self.node.name, "role": self.node.role, "topology_role": self.node.topology_role},
            "options": asdict(self.options),
            "phases": [asdict(p) for p in self.phases],
            "baseline": asdict(self.baseline) if self.baseline else None,
            "timing": {"t0_mono_ns": self.t0_ns, "t1_mono_ns": self.t1_ns},
            "measured": {k: (repr(v) if v is NOT_APPLICABLE or v is NOT_MEASURED else v)
                         for k, v in self.measured.items()},
            "verdict": None if self.verdict is None else {
                "passed": self.verdict.passed, "results": [asdict(r) for r in self.verdict.results]},
            "abort_checks": self.abort_checks,
            "facts": self.facts,
            "disclosures": list(dict.fromkeys(self.disclosures)),
            "evidence_dir": str(self.run_dir),
        }


async def run_item(item: RunPlanItem, profile: EnvProfile, options: RunOptions) -> dict[str, Any]:
    return await TestOrchestrator(item, profile, options).run()
