"""NL-N-I02: a connection-slot leak by one application module -- an internal noisy neighbour whose
shared resources are the server's connection slots, row locks (2b) and the CPU spent refusing logins
(2c). Source: docs/Resilience_Noisy_Neighbour_Scenario_Briefing.pdf, card I2; spec 010.

The leaking module logs in as the environment's leak login, which the operator created with a
CONNECTION LIMIT; the harness plays it (fault.connection_leak). A probe plays the other modules: once
a second, from the baseline to the end, it opens a NEW connection as another login -- the customers
open theirs once and keep them, so only a new login shows whether the leak took the free slots.

  2a idle               the leak fills its limit with idle connections and keeps trying: every
                        attempt past the limit must be refused by the ROLE's limit, within 1 s. On its
                        own login (node.idle_leak) the operator also set idle_session_timeout: the
                        database must end each idle connection itself, in a window around the timeout
                        counted from its login, and a new login of the leak must then succeed
  2b open transactions  five sessions lock all ten district rows of one warehouse the clerks use
                        and go silent; the database must end them (idle_in_transaction_session_timeout),
                        undo their updates and let that warehouse's clerks continue; the other clerks
                        keep their rate (compared with 2d)
  2d control            the same on a warehouse no clerk uses: nobody is blocked; its per-warehouse
                        rate is stored for 2b
  2c storm              the limit filled, then logins at three rates: the leak stays contained and the
                        customers keep at least 70% of their TPS and at most 2x their p99. The logins
                        come from storm processes of their own, one per harness CPU but one, and only as
                        many as can each have 2 attempts in flight (one spare); 100% is the most the
                        pilot measured them sending together with 1 each, each under 80% of its core

Every threshold is NEEDS SIGN-OFF (I2 is not a Framework row) except data safety (Framework §16.3).

The run is INVALID (stopped, never a pass) when it could not be valid: the leak login is missing,
cannot log in, has no limit or is a superuser (a superuser ignores CONNECTION LIMIT); the probe's
login is a superuser (it could use the reserved slots and never be refused); fewer than
`free_slots_min` slots are free once the leak's limit and the probe are counted (the leak would
then fill the server, which is NL-R-04's question, not this one); the baseline missed the planned
rate; 2b's layout blocks too many clerks; 2c has no pilot, or one that measured the whole host's
CPU instead of its own process's, or one measured with anything its rate depends on different (pilot
version, harness host, CPUs, CPU model, Python, driver, TLS library, server version, password method),
or none with as many storm processes as the run has; 2a's idle-session timeout would end the leaked connections
before the refusals were tested, or too late to be seen within the hold; and, after the fault, when
2c's storm did not run every level (or a level on every storm process), a level's attempts stayed
below RATE_REACHED of its target, a storm process averaged STORM_PROC_CPU_MAX_PCT of a core or more
in a level (or was not measured), the workload driver's loop ran DRIVER_LAG_MAX_S late in a level,
or the top level's logins cost the harness PILOT_COST_DROP_MAX less CPU than the pilot's (or could not
be compared):
the harness did not deliver, or may not have delivered, the planned load, or may itself have slowed
the customers -- the measures are kept, no verdict. During the fault, a moment with no free slot
fails `free_slots_min >= 1`.

The clerks abandon a transaction only after the TPC-C workload's TPCC_TXN_TIMEOUT_S (120 s), longer
than the leak's 60 s timeout, so in 2b the warehouse's clerks wait until the database ends the leak
(with a shorter bound they would give up and retry until then). The wait is judged as when they
resume: the first New-Order or Payment of that warehouse started after the leak began commits
within the timeout + wait_grace_s of its start.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import platform
import re
import socket
import time
from collections.abc import Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

from resilience_tests.analysis import rto_decomposer
from resilience_tests.analysis.degradation import load_ratios
from resilience_tests.analysis.predicates import NOT_APPLICABLE, NOT_MEASURED
from resilience_tests.control.faults.analytics import duration_s
from resilience_tests.control.faults.base import HeldFault, PhaseAbort, Sampler, register_fault
from resilience_tests.execution.injectors.connection_leak import (CORES_KEPT, RATE_REACHED, as_int, choose_warehouse,
                                                                 confirm_leak, free_after_leak, harness_cpus)
from resilience_tests.execution.workload import contract
from resilience_tests.execution.workload.driver import TPCC_TXN_TIMEOUT_S
from resilience_tests.execution.workload.markers import (ACKED_JOURNAL, MARKER_JOURNAL, journal_paths,
                                                         read_journal)

SOURCE = "connection_leak"            # event stream source of the samples and the probe
NORMAL_TPS_FRACTION = 0.95            # back to normal: as NL-N-I01 (NEEDS SIGN-OFF, pending the lead)
RECOVERY_LIMIT_S = 60.0
RECOVERY_WATCH_S = 300.0
RECOVERY_WATCH_SLACK_S = 10.0
RATE_KEPT_FRACTION = 0.95             # the baseline must have kept the planned rate
SAMPLE_INTERVAL_S = 1.0
PROBE_INTERVAL_S = 1.0
SAMPLE_RETRY_S = 5.0
WRITE_GAP_EDGE_S = 5.0
PROBE_BASELINE_MIN = 10               # probes needed in the baseline for its p99
LOCKING_TYPES = (contract.NEW_ORDER, contract.PAYMENT)   # the clerks' transactions that update district rows
JOURNAL_LOOKBACK_S = 30.0             # a transaction started this long before the window may end in it
CONTROL_FILE = "connection-leak-control.json"
PILOT_FILE = "connection-leak-pilot.json"
PILOT_CPU_MAX_PCT = 80.0              # the pilot's rate is the highest with its own process's CPU below this
PILOT_CPU_MEASURE = "process"         # what the pilot's CPU is: its own process, 100% = one core
STORM_PROC_CPU_MAX_PCT = PILOT_CPU_MAX_PCT   # 2c: a level whose storm process averaged this much is invalid
PILOT_STOP_AFTER = 3                  # the pilot stops after this many steps in a row that cannot set the storm's rate
DRIVER_LAG_MAX_S = 0.1                # 2c: a level where the workload driver's loop ran this late is invalid (NEEDS SIGN-OFF)
PILOT_VERSION = 2                     # what the pilot measures and how; a pilot of another version is refused
PILOT_COST_DROP_MAX = 0.25            # 2c: storm logins cheaper than the pilot's by more than this: pilot out of date
                                      # (NEEDS SIGN-OFF)
ROLE_KEYS = ("role_exists", "role_can_login", "role_superuser", "role_connection_limit",
             "role_idle_in_transaction_session_timeout", "role_idle_session_timeout", "role_statement_timeout",
             "role_lock_timeout")
IDLE_STATES = ("idle", "idle in transaction")
IDLE_REFUSAL_MARGIN_S = 5.0           # 2a: the first leaked connection must outlive the last refused login by this
RELOGIN_SLACK_S = 10.0                # 2a: the re-login waits at most this past the last expected end
RELOGIN_SETTLE_S = 1.0                # 2a: and this long after every leaked connection is gone
RELOGIN_POLL_S = 0.5
RELOGIN_WATCH_S = 30.0                # 2a: room the hold must leave after the last expected end


def round_up(value: float, digits: int = 4) -> float:
    """`value` rounded UP at `digits` decimals, for a measure judged against an upper limit (<=): rounding
    to the nearest could turn a value just over its limit into one exactly on it -- a false pass. The
    tiny allowance keeps a value already exact at `digits` (2.0 from float arithmetic) where it is."""
    scale = 10 ** digits
    return math.ceil(value * scale - 1e-9) / scale


# --- pure helpers ---------------------------------------------------------------------------------

def leak_timeout_s(observed: dict[str, Any] | None) -> float | None:
    """The idle-in-transaction timeout in force for the leak login's sessions: its own role setting
    when set, else the server's; None when off (0) or unreadable."""
    o = observed or {}
    own = o.get("role_idle_in_transaction_session_timeout")
    return duration_s(own if own is not None else o.get("idle_in_transaction_session_timeout"))


def idle_session_timeout_s(observed: dict[str, Any] | None) -> float | None:
    """The idle-session timeout in force for the leak login's connections (2a): its own role setting
    when set, else the server's; None when off (0) or unreadable."""
    o = observed or {}
    own = o.get("role_idle_session_timeout")
    return duration_s(own if own is not None else o.get("idle_session_timeout"))


def idle_endings(leaked: list[dict[str, Any]], timeout_s: float, early_s: float, late_s: float) -> dict[str, Any]:
    """2a: how the leaked idle connections ended. A connection's life runs from its login to when it
    was gone; it ended right when the database ended it (not the harness) with a life between
    timeout - early_s and timeout + late_s -- too early is a defect as much as too late."""
    lives = [(r["gone_mono_ns"] - r["idle_mono_ns"]) / 1e9 for r in leaked
             if r.get("gone_mono_ns") and r.get("idle_mono_ns")]
    low, high = timeout_s - early_s, timeout_s + late_s
    in_window = sum(1 for r in leaked if r.get("ended_by") == "server" and r.get("gone_mono_ns") and r.get("idle_mono_ns")
                    and low <= (r["gone_mono_ns"] - r["idle_mono_ns"]) / 1e9 <= high)
    by: dict[str, int] = {}
    for r in leaked:
        key = str(r.get("ended_by") or "not ended")
        by[key] = by.get(key, 0) + 1
    return {"sessions": len(leaked), "in_window": in_window, "timeout_s": timeout_s, "window_s": [low, high],
            "by": by, "life_min_s": round(min(lives), 3) if lives else None,
            "life_max_s": round(max(lives), 3) if lives else None, "all_ended": len(lives) == len(leaked)}


def p99(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(0.99 * len(ordered)) - 1)]


def refusals(attempts: list[dict[str, Any]]) -> tuple[int, int, float | None]:
    """(refused, wrong, slowest answer) over the attempts that did not open: a refusal is right only
    when the ROLE's limit refused it; another refusal (the server full, the reserved slots) or no
    answer is wrong."""
    answered = [a for a in attempts if a.get("outcome") in ("refused", "error")]
    refused = sum(1 for a in answered if a.get("outcome") == "refused")
    wrong = sum(1 for a in answered if not (a.get("outcome") == "refused" and a.get("kind") == "role_limit"))
    slowest = max((float(a.get("seconds") or 0.0) for a in answered), default=None)
    return refused, wrong, slowest


def storm_refusals(levels: list[dict[str, Any]]) -> tuple[int, int, float | None]:
    """The same over the storm's level counters (opened past a full limit counts as wrong)."""
    refused = sum(sum((lv.get("refused") or {}).values()) for lv in levels)
    right = sum(int((lv.get("refused") or {}).get("role_limit", 0)) for lv in levels)
    errors = sum(int(lv.get("errors") or 0) for lv in levels)
    opened = sum(int(lv.get("opened") or 0) for lv in levels)
    slowest = max((float(lv.get("max_s") or 0.0) for lv in levels if lv.get("attempts")), default=None)
    return refused, (refused - right) + errors + opened, slowest


def slot_figures(samples: list[dict[str, Any]], limit: int | None) -> dict[str, Any]:
    """From the 1-second samples during the fault: most leak sessions, samples above the limit, the
    fewest free slots."""
    if not samples:
        return {}
    out: dict[str, Any] = {"leak_sessions_max": max(int(s.get("leak_sessions") or 0) for s in samples),
                           "free_slots_min": min(int(s.get("free")) for s in samples if s.get("free") is not None),
                           "clerks_blocked_max": max(int(s.get("blocked") or 0) for s in samples)}
    waiting = [int(s["waiting"]) for s in samples if s.get("waiting") is not None]
    if waiting:            # evidence: also those queued behind a session waiting on the leak
        out["clerks_waiting_max"] = max(waiting)
    if limit is not None:
        out["leak_over_limit"] = sum(1 for s in samples if int(s.get("leak_sessions") or 0) > limit)
    return out


def culprit_visible(samples: list[dict[str, Any]], leak_role: str | None, needs_blocker: bool) -> tuple[bool, str | None]:
    """The leaker can be named from the database's own activity view: its sessions were seen, each one
    with a state showing its role (a session still starting has no state yet and is left aside); in
    2b a leaked session was also seen as a clerk's blocker."""
    seen = [x for s in samples for x in s.get("leak") or [] if x.get("state") is not None]
    if not seen:
        return False, "no leak session was seen in the database's activity view"
    wrong = [x for x in seen if x.get("role") != leak_role]
    if wrong:
        return False, f"{len(wrong)} tagged session(s) did not show the leak login as their role"
    if needs_blocker and not any(int(s.get("blocked") or 0) >= 1 for s in samples):
        return False, "no clerk was seen blocked by a leaked session"
    return True, None


def journal_index(run_dir: Path, since_wall: float) -> tuple[dict[str, tuple[str, float]], list[dict[str, Any]]]:
    """The clerks' New-Order and Payment transactions from the workload's journals: {uuid: (type, start
    wall time)} from the marker journal, and the acknowledged lines (uuid, home warehouse w, t_ack)."""
    started: dict[str, tuple[str, float]] = {}
    for path in journal_paths(run_dir, MARKER_JOURNAL):
        for r in read_journal(path).records:
            if r.get("type") in LOCKING_TYPES and float(r.get("t_pre") or 0) >= since_wall:
                started[str(r["uuid"])] = (str(r["type"]), float(r["t_pre"]))
    acked = []
    for path in journal_paths(run_dir, ACKED_JOURNAL):
        for r in read_journal(path).records:
            if str(r.get("uuid")) in started and r.get("w") is not None and r.get("t_ack") is not None:
                acked.append({"uuid": str(r["uuid"]), "w": int(r["w"]), "t_ack": float(r["t_ack"])})
    return started, acked


def warehouse_rates(acked: list[dict[str, Any]], start_wall: float, end_wall: float) -> dict[int, float]:
    """Committed New-Order + Payment per second, per home warehouse, acknowledged inside the window."""
    seconds = end_wall - start_wall
    counts: dict[int, int] = {}
    for a in acked:
        if start_wall <= a["t_ack"] < end_wall:
            counts[a["w"]] = counts.get(a["w"], 0) + 1
    return {w: n / seconds for w, n in counts.items()} if seconds > 0 else {}


def resumed_after_s(started: dict[str, tuple[str, float]], acked: list[dict[str, Any]], warehouse: int,
                    leak_wall: float) -> float | None:
    """Seconds from the leak's start to the first commit of a New-Order or Payment of `warehouse`
    that started after the leak began (each of those had to wait for the leaked rows); None: none
    committed."""
    times = [a["t_ack"] for a in acked if a["w"] == warehouse and started[a["uuid"]][1] > leak_wall]
    return round(min(times) - leak_wall, 3) if times else None


def pilot_rate(results: list[dict[str, Any]], cpu_max_pct: float = PILOT_CPU_MAX_PCT) -> dict[str, Any] | None:
    """The pilot's answer: the highest attempt rate with the pilot process's own CPU below `cpu_max_pct`
    (of one core) and every refusal the role's own; None when no step qualifies."""
    ok = [r for r in results if r.get("cpu_busy_pct", 100.0) < cpu_max_pct and not r.get("wrong")
          and r.get("rate_per_s", 0) > 0]
    return max(ok, key=lambda r: r["rate_per_s"]) if ok else None


def pilot_should_stop(steps: list[dict[str, Any]], cpu_max_pct: float = PILOT_CPU_MAX_PCT,
                      after: int = PILOT_STOP_AFTER) -> bool:
    """The pilot may stop: its last `after` steps all failed pilot_rate's test (own CPU at or over
    `cpu_max_pct`, a wrong refusal, or no attempt). Each refused login costs the pilot process about the
    same CPU (it logs in fully before the limit refuses it), so more attempts in flight only raise its
    CPU: on 10 Dec 2026 the pilot ran 72 steps (12 minutes), 80.7% of a core at the second and up to
    99.7% after, and only the first counted. Three in a row leave room for one noisy reading."""
    last = steps[-after:]
    return len(last) == after and pilot_rate(last, cpu_max_pct) is None


def pilot_steps(processes: int, cap: int) -> list[tuple[int, int]]:
    """The pilot's steps, (storm processes, attempts in flight each): 1, 2, ... `processes` with one
    attempt each -- a run with fewer free slots has fewer processes and finds its step there -- then
    all of them with 2, 3, ... each while the cap allows."""
    steps = [(p, 1) for p in range(1, processes + 1)]
    k = 2
    while processes * k <= cap:
        steps.append((processes, k))
        k += 1
    return steps


def harness_identity() -> dict[str, Any]:
    """The harness host the pilot ran on: the rate one process can send depends on its CPU, so a pilot
    from another host or another CPU count does not hold for this one."""
    return {"harness_host": socket.gethostname(), "harness_cpus": harness_cpus()}


def cpu_model() -> str | None:
    """The harness host's CPU model (Linux), so a VM moved to other hardware is noticed."""
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or None


def pilot_identity(observed: Mapping[str, Any] | None, client: Mapping[str, Any] | None) -> dict[str, Any]:
    """Everything the pilot's rate depends on that can be read: the pilot's own version, the harness
    host, its CPUs and CPU model, the harness-side software of a login (Python, driver, TLS library:
    the client's half of the password check) and the server's version and password method. A saved
    pilot is used only while all of it is the same; what cannot be read here (a pg_hba.conf change,
    busier neighbours on the VM's host) the run's own CPU per login shows (pilot_understates)."""
    o, c = observed or {}, client or {}
    return {"pilot_version": PILOT_VERSION, **harness_identity(), "cpu_model": cpu_model(),
            "python": c.get("python"), "driver": c.get("driver"), "openssl": c.get("openssl"),
            "server_version": o.get("server_version"), "password_encryption": o.get("password_encryption")}


def pilot_ms_per_login(step: Mapping[str, Any]) -> float | None:
    """The pilot step's CPU per login in one storm process (ms): its processes' mean CPU over the
    logins each sent a second."""
    each = [float(x) for x in step.get("cpu_each_pct") or [] if isinstance(x, (int, float))]
    cpu = sum(each) / len(each) if each else step.get("cpu_busy_pct")
    per_process = float(step.get("rate_per_s") or 0) / max(1, int(step.get("processes") or 1))
    return round(float(cpu) / 100 / per_process * 1000, 3) if cpu is not None and per_process > 0 else None


def run_ms_per_login(cpu_each: list[Any] | None, seconds: float, attempts: int) -> float | None:
    """A storm level's CPU per login (ms): all its processes' CPU over the level, over its logins."""
    if not cpu_each or not attempts or seconds <= 0 or any(not isinstance(x, (int, float)) for x in cpu_each):
        return None
    return round(sum(float(x) for x in cpu_each) / 100 * seconds / attempts * 1000, 3)


def pilot_rate_within(pilot: Mapping[str, Any], cap: int, cpu_max_pct: float = PILOT_CPU_MAX_PCT,
                      processes: int = 1, per_process: int | None = None) -> dict[str, Any] | None:
    """The storm's 100% level: the pilot's best step made by as many storm processes as this run has,
    each with no more attempts in flight than its share (`per_process`), and at most `cap` in all -- the
    most this run's storm may have at once. The pilot can have more slots free (the run's own probers
    and samplers are not connected then), and a level set by a step the run cannot copy would fail the
    run's attempt rate on the harness's account, not the database's. None when no step fits. (A step
    of an older pilot has no `processes`: one process with all its attempts.)"""
    def fits(s: Mapping[str, Any]) -> bool:
        total = int(s.get("in_flight") or 0)
        return (total <= cap and int(s.get("processes") or 1) == processes
                and (per_process is None or int(s.get("per_process") or total) <= per_process))
    return pilot_rate([s for s in pilot.get("steps") or [] if fits(s)], cpu_max_pct)


def percentile_ratios(window: Any, baseline: Any) -> dict[str, Any]:
    """2c evidence per level: its p50 and p95 against the baseline's. The rule is on p99, which a few
    slow seconds of the baseline can raise far above its normal seconds (11 Dec 2026: p99 48.7 ms,
    p95 5.8 ms), so a slowdown of the typical transaction could stay under it; these show it."""
    out: dict[str, Any] = {}
    for q in ("p50", "p95"):
        level, base = getattr(window, f"{q}_ms", None), getattr(baseline, f"{q}_ms", None)
        out[f"{q}_ms"] = None if level is None else round(float(level), 2)
        out[f"{q}_ratio"] = round(float(level) / float(base), 4) if level is not None and base else None
    return out


def driver_figures(samples: list[Any], start_ns: int, end_ns: int) -> dict[str, Any]:
    """2c per level, from the workload's own once-a-second driver_load events: how late its worker
    processes' event loops ran at worst and their highest CPU share (of a core). None when no sample
    fell inside the level."""
    inside = [e.data for e in samples if start_ns <= e.t_mono_ns <= end_ns]
    lags = [float(x) for d in inside for x in d.get("loop_lag_s") or []]
    cpus = [float(x) for d in inside for x in d.get("cpu_share") or []]
    return {"driver_loop_lag_max_s": round(max(lags), 4) if lags else None,
            "driver_cpu_share_max": round(max(cpus), 3) if cpus else None}


def read_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


# --- samplers ---------------------------------------------------------------------------------------

class _Loop:
    """A background loop recording into the event stream every `interval_s`; a reading that cannot be
    taken is recorded as unavailable, never as a number."""

    name = ""
    interval_s = 1.0

    def __init__(self, adapter: Any, stream: Any) -> None:
        self.adapter, self.stream = adapter, stream
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name=self.name)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def read(self) -> tuple[str, dict[str, Any]]:
        raise NotImplementedError

    async def _loop(self) -> None:
        while True:
            started = time.monotonic()
            try:
                kind, data = await self.read()
                self.stream.emit(SOURCE, kind, **data)
                await asyncio.sleep(max(0.0, self.interval_s - (time.monotonic() - started)))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 -- evidence; retried
                self.stream.emit(SOURCE, f"{self.name}_unavailable", error=f"{type(exc).__name__}: {exc}"[:300])
                await asyncio.sleep(SAMPLE_RETRY_S)


class LeakSampler(_Loop):
    """Connection slots, the leak's sessions and the clerks they block, every second."""

    name, interval_s = "leak_sampler", SAMPLE_INTERVAL_S

    async def read(self) -> tuple[str, dict[str, Any]]:
        return "sample", await self.adapter.leak_sample()


class ProbeSampler(_Loop):
    """The other module: one new connection every second as the probe login."""

    name, interval_s = "probe", PROBE_INTERVAL_S

    async def read(self) -> tuple[str, dict[str, Any]]:
        return "probe", await self.adapter.probe_connect()


# --- the behaviour --------------------------------------------------------------------------------

@register_fault
class ConnectionLeakFault(HeldFault):
    fault_type = "connection_leak"
    fact_key = "connection_leak"

    def __init__(self, ctx: Any) -> None:
        super().__init__(ctx)
        self._observed: dict[str, Any] | None = None
        self._baseline_ns: dict[str, int] = {}
        self._pilot: dict[str, Any] | None = None
        self._storm_max: dict[str, Any] | None = None   # the pilot step the storm's levels are shares of
        self._levels: list[dict[str, Any]] = []           # storm: one per level, with its load window

    @property
    def plan(self) -> Any:
        plan = self.ctx.scenario.fault.connection_leak
        assert plan is not None      # the catalog requires it for connection_leak
        return plan

    def limit(self) -> int | None:
        return as_int((self._observed or {}).get("role_connection_limit"))

    # --- init ------------------------------------------------------------------------------------

    async def observe_settings(self) -> dict[str, str]:
        """Read only, at init and again in validate (settings_unchanged); the first reading also
        refuses a target on which the test could not be valid."""
        observed = await self.ctx.adapter.observe_leak_settings(login=self.plan.login)
        if self._observed is None:
            self._observed = dict(observed)
            self._check_target(observed)
        return {k: ("" if v is None else str(v)) for k, v in observed.items()}

    def _check_target(self, o: dict[str, Any]) -> None:
        login = o.get("leak_login")
        if o.get("role_exists") != "true" or o.get("role_can_login") != "true":
            raise PhaseAbort(f"invalid run: the leak login {login!r} does not exist on the target or cannot log in")
        if o.get("role_superuser") != "false":
            raise PhaseAbort(f"invalid run: the leak login {login!r} is a superuser (or its role could not be read): "
                             "a superuser ignores CONNECTION LIMIT, so the limit could never be tested")
        limit = as_int(o.get("role_connection_limit"))
        if limit is None or limit < 1:
            raise PhaseAbort(f"invalid run: the leak login {login!r} has no connection limit "
                             f"({o.get('role_connection_limit')!r}); the operator sets CONNECTION LIMIT on the role")
        if o.get("probe_superuser") != "false":
            raise PhaseAbort(f"invalid run: the probe's login {o.get('probe_login')!r} is a superuser (or unknown): it "
                             "could use the slots kept for superusers and never be refused, so the check would mean nothing")
        if self.plan.mode == "open_transactions":
            missing = [n for n, k in (("USAGE on schema resilience_tpcc", "district_usage"),
                                      ("SELECT on resilience_tpcc.district", "district_select"),
                                      ("UPDATE on resilience_tpcc.district", "district_update")) if o.get(k) != "true"]
            if missing:
                raise PhaseAbort(f"invalid run: the leak login {login!r} lacks {', '.join(missing)}, so its "
                                 "transactions could not lock the district rows (the operator grants them)")
        if self.plan.mode == "idle" and idle_session_timeout_s(o) is None:
            self.ctx.facts["idle_timeout_off"] = (
                "the leak login's connections have no idle-session timeout (role and server 0): the database "
                "cannot give the leaked slots back by itself, so the harness closes them at fault.duration; "
                "recorded as a finding")
        if self.plan.mode == "open_transactions" and leak_timeout_s(o) is None:
            self.ctx.facts["leak_timeout_off"] = (
                "the leak login's sessions have no idle-in-transaction timeout (role and server 0): the database "
                "cannot end a leaked transaction, so the harness ends it at fault.duration; recorded as a finding")

    def slo_tps_fraction(self) -> float | None:
        return NORMAL_TPS_FRACTION

    def slo_tps_window_s(self) -> float | None:
        return rto_decomposer.SLO_SUSTAIN_S

    def phase_extension_s(self, phase: str) -> float:
        if phase != "recovery":
            return super().phase_extension_s(phase)
        needed = max(RECOVERY_WATCH_S, RECOVERY_LIMIT_S + rto_decomposer.SLO_SUSTAIN_S + RECOVERY_WATCH_SLACK_S)
        return max(0.0, needed - self.ctx.phase_timeout_s("recovery"))

    # --- baseline and the hold -------------------------------------------------------------------

    def samplers(self) -> list[Sampler]:
        return [LeakSampler(self.ctx.adapter, self.ctx.stream), ProbeSampler(self.ctx.adapter, self.ctx.stream)]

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

    def _pilot_path(self) -> Path:
        return self.ctx.run_dir.parent / PILOT_FILE

    def _control_path(self) -> Path:
        return self.ctx.run_dir.parent / CONTROL_FILE

    async def before_inject(self) -> None:
        """The validity rules that need the baseline, checked before anything is applied."""
        await super().before_inject()
        ctx, plan = self.ctx, self.plan
        rate, baseline = self.planned_rate(), ctx.baseline
        if not rate:
            raise PhaseAbort("invalid run: the customers' planned rate is not known, so the baseline cannot be "
                             "checked against it")
        if baseline is not None and baseline.tps < RATE_KEPT_FRACTION * rate:
            raise PhaseAbort(f"invalid run: the baseline delivered {baseline.tps:.1f} TPS, below "
                             f"{RATE_KEPT_FRACTION:.0%} of the planned {rate:g} TPS")
        limit = self.limit()
        assert limit is not None      # _check_target refused otherwise
        slots = await ctx.adapter.leak_slots()
        free = free_after_leak(slots, limit)
        budget = {"usable": slots["usable"], "in_use": slots["client_backends"], "leak_limit": limit, "probe": 1,
                  "free_after_leak": free, "free_slots_min": plan.free_slots_min}
        ctx.facts["leak_budget"] = budget
        if free < plan.free_slots_min:
            raise PhaseAbort(f"invalid run: {slots['usable']} usable slots - {slots['client_backends']} in use - "
                             f"{limit} for the leak - 1 for the probe leaves {free} free, fewer than "
                             f"{plan.free_slots_min}: the leak would bring the whole server near full, which is not "
                             "what this scenario tests (raise max_connections, or end other sessions)")
        if plan.mode == "open_transactions":
            self._check_layout(ctx.adapter.tpcc_layout())
        if plan.mode == "idle":
            self._check_idle_timeout(limit)
        if plan.mode == "storm":
            pilot = (read_json(self._pilot_path()).get(ctx.node.name) or {})
            if not pilot.get("max_rate_per_s"):
                raise PhaseAbort(f"invalid run: no storm pilot for {ctx.node.name} in {self._pilot_path()}; run "
                                 "`python -m resilience_tests.control.leak_pilot --env <profile>` first")
            if pilot.get("cpu_measure") != PILOT_CPU_MEASURE:
                raise PhaseAbort(f"invalid run: the storm pilot for {ctx.node.name} in {self._pilot_path()} measured the "
                                 "whole harness host's CPU, which cannot show one busy core; its rate may be more than "
                                 "one process can deliver. Run `python -m resilience_tests.control.leak_pilot --env "
                                 "<profile>` again (it now measures its own process)")
            here = pilot_identity(self._observed, ctx.adapter.leak_client_versions())
            changed = {k: {"pilot": pilot.get(k), "now": v} for k, v in here.items() if pilot.get(k) != v}
            if changed:
                ctx.facts["leak_pilot_changed"] = changed
                raise PhaseAbort(f"invalid run: the storm pilot for {ctx.node.name} in {self._pilot_path()} was measured "
                                 "with something its rate depends on different: "
                                 + "; ".join(f"{k} {d['pilot']!r} then, {d['now']!r} now" for k, d in changed.items())
                                 + ". Run `python -m resilience_tests.control.leak_pilot --env <profile>` again "
                                 "(about 30 s, with no workload running)")
            self._pilot = pilot
            ctx.facts["leak_pilot"] = pilot

    def _check_idle_timeout(self, limit: int) -> None:
        """2a: the idle-session timeout must leave every leaked connection open until the last refused
        login was made, and end the last one early enough to be seen, with the re-login, in the hold."""
        plan, timeout = self.plan, idle_session_timeout_s(self._observed)
        if timeout is None:
            return
        last_attempt_s = (limit + plan.extra_attempts - 1) * plan.step_s
        if timeout - plan.idle_end_early_s <= last_attempt_s + IDLE_REFUSAL_MARGIN_S:
            raise PhaseAbort(f"invalid run: the leak login's idle-session timeout ({timeout:g} s) would end the first "
                             f"leaked connections before the last refused login at about {last_attempt_s:g} s (+ "
                             f"{IDLE_REFUSAL_MARGIN_S:g} s): the limit could not be tested with all {limit} held "
                             "(the operator sets a longer timeout)")
        hold = float(self.ctx.scenario.fault.duration)
        needed = (limit - 1) * plan.step_s + timeout + plan.idle_end_late_s + RELOGIN_WATCH_S
        if needed > hold:
            raise PhaseAbort(f"invalid run: with an idle-session timeout of {timeout:g} s the last leaked connection "
                             f"ends at about {(limit - 1) * plan.step_s + timeout:g} s, and its end and the re-login "
                             f"need {needed:g} s of the {hold:g} s hold (a shorter timeout, or a longer fault.duration)")

    def _check_layout(self, layout: dict[str, Any] | None) -> None:
        plan, layout = self.plan, layout or {}
        warehouses = int(layout.get("warehouses") or 0)
        active = int(layout.get("active_warehouses") or warehouses or 0)
        clerks = int(self.ctx.scenario.workload.concurrency)
        max_conn = as_int((self._observed or {}).get("max_connections")) or 0
        chosen = choose_warehouse(plan, layout)
        self.ctx.facts["leak_layout"] = {"warehouses": warehouses, "active_warehouses": active, "clerks": clerks,
                                         "warehouse": chosen, "kind": plan.warehouse}
        if chosen is None:
            raise PhaseAbort(f"invalid run: the TPC-C layout has no {plan.warehouse} warehouse for the leaked "
                             "transactions")
        if plan.warehouse == "active":
            if active < 2:
                raise PhaseAbort(f"invalid run: {active} active warehouse(s): with fewer than 2 no clerks are left "
                                 "outside the locked warehouse to compare")
            per = clerks / active
            if per > plan.blocked_share_max * max_conn:
                raise PhaseAbort(f"invalid run: {clerks} clerks on {active} warehouses puts {per:g} clerks on the locked "
                                 f"warehouse, more than {plan.blocked_share_max:.0%} of max_connections ({max_conn})")

    async def hold_and_release(self) -> dict[str, Any]:
        if self.plan.mode == "storm":
            return await self._storm_hold()
        timeout = idle_session_timeout_s(self._observed) if self.plan.mode == "idle" else None
        if timeout is None:
            return await super().hold_and_release()
        relogin = asyncio.create_task(self._relogin_when_freed(timeout), name="leak-relogin")
        try:
            return await super().hold_and_release()
        finally:
            if not relogin.done():
                relogin.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await relogin

    async def _relogin_when_freed(self, timeout: float) -> None:
        """2a, during the hold: once every leaked connection is gone (or a little past the moment the
        last one should have been ended), one new login as the leak login -- the slots came back."""
        ctx, plan = self.ctx, self.plan
        limit = self.limit() or 0
        start = ctx.t0_ns or time.monotonic_ns()
        deadline = start + int(((limit - 1) * plan.step_s + timeout + plan.idle_end_late_s + RELOGIN_SLACK_S) * 1e9)
        all_gone = False
        try:
            while time.monotonic_ns() < deadline:
                state = await ctx.adapter.leak_state()
                leaked = list(state.get("leaked") or [])
                done = len(state.get("attempts") or []) >= limit + plan.extra_attempts
                if done and leaked and all(r.get("gone_mono_ns") for r in leaked):
                    all_gone = True
                    break
                await asyncio.sleep(RELOGIN_POLL_S)
            await asyncio.sleep(RELOGIN_SETTLE_S)
            rec = await ctx.adapter.leak_relogin()
            ctx.facts["idle_relogin"] = {**rec, "after_all_ended": all_gone}
            ctx.emit("idle_relogin", outcome=rec.get("outcome"), refusal=rec.get("kind"), after_all_ended=all_gone)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 -- recorded; idle_relogin_ok is then not measured
            ctx.facts["idle_relogin"] = {"error": f"{type(exc).__name__}: {exc}"[:300]}

    async def _storm_hold(self) -> dict[str, Any]:
        """The storm: the limit fills, then each level for storm_level_s with its own load window; then
        the release (T1), as every held fault."""
        ctx, plan = self.ctx, self.plan
        assert self._storm_max is not None    # after_inject refused otherwise
        window: dict[str, Any] = {"planned_s": plan.storm_duration_s(), "start_wall_s": time.time(),
                                  "start_mono_ns": time.monotonic_ns()}
        ctx.facts["hold"] = window
        ctx.emit("hold_start", planned_s=window["planned_s"])
        await asyncio.sleep(plan.storm_fill_s)
        for i, share in enumerate(plan.storm_levels):
            rate = round(share * float(self._storm_max["rate_per_s"]), 3)
            await ctx.adapter.set_storm_rate(rate, i)
            ctx.open_load_window()
            start = time.monotonic_ns()
            await asyncio.sleep(plan.storm_level_s)
            load = ctx.close_load_window()
            self._levels.append({"level": i, "share": share, "rate_target": rate, "start_mono_ns": start,
                                 "end_mono_ns": time.monotonic_ns(), "load": load})
            ctx.emit("storm_level_end", level=i, rate_target=rate, tps=load.tps, p99_ms=load.p99_ms)
        await ctx.adapter.set_storm_rate(0.0, len(plan.storm_levels))
        window.update(end_wall_s=time.time(), end_mono_ns=time.monotonic_ns())
        ctx.emit("hold_end")
        entry, released = await ctx.revert_fault()
        ctx.set_t1(time.monotonic_ns())
        ctx.mark_fault_reverted(entry, released)
        ctx.emit("t1", t1_mono_ns=ctx.t1_ns, action="fault released after hold")
        self._released = {"held_s": round((window["end_mono_ns"] - window["start_mono_ns"]) / 1e9, 3),
                          "released": released}
        return self._released

    async def after_inject(self, detail: dict[str, Any]) -> None:
        d, plan, o = self.ctx.disclosures, self.plan, self._observed or {}
        d.append(f"Leaking module: the login {detail.get('login')!r} (tag {detail.get('application_name')}), created by "
                 f"the operator with CONNECTION LIMIT {o.get('role_connection_limit')}; its role settings were read, "
                 "never written.")
        d.append(f"The other module: a new connection every second as the login {o.get('probe_login')!r} (not a "
                 "superuser), from the baseline to the end; the customers log in as the harness role, which has no "
                 "limit, and keep their connections.")
        budget = self.ctx.facts.get("leak_budget") or {}
        d.append(f"Connection budget before the fault: {budget.get('usable')} usable slots, {budget.get('in_use')} in "
                 f"use, {budget.get('leak_limit')} for the leak, 1 for the probe: {budget.get('free_after_leak')} free "
                 f"(at least {plan.free_slots_min} required; NEEDS SIGN-OFF).")
        if plan.mode == "open_transactions":
            d.append(f"Leaked transactions: {plan.sessions} sessions each updated their own districts of warehouse "
                     f"{detail.get('warehouse')} ({plan.warehouse}) and went silent; idle-in-transaction timeout in "
                     f"force for them: {leak_timeout_s(o)} s; the harness's cap: fault.duration "
                     f"{self.ctx.scenario.fault.duration} s.")
            d.append("Per-warehouse figures come from the workload's journals: New-Order and Payment (the transactions "
                     "that update district rows); Delivery and the read-only types are not split by warehouse there.")
            d.append(f"The clerks abandon a transaction after {TPCC_TXN_TIMEOUT_S:g} s (asking the server to stop it "
                     "first), so a locked warehouse's clerk that waits longer sees a time-out; their wait is judged by "
                     "when they resume (w_clerks_resumed).")
        if plan.mode == "idle":
            t = idle_session_timeout_s(o)
            if t is None:
                d.append("The leak login has no idle-session timeout (role and server 0): the database cannot end its "
                         "idle connections, so the harness closes them at the end; recorded as a finding.")
            else:
                d.append(f"Idle-session timeout in force for the leak login's connections: {t:g} s (role setting "
                         f"{o.get('role_idle_session_timeout')!r}, server {o.get('idle_session_timeout')!r}), set by the "
                         f"operator. The database must end each leaked connection itself between "
                         f"{t - plan.idle_end_early_s:g} and {t + plan.idle_end_late_s:g} s after its login (NEEDS "
                         "SIGN-OFF), and one new login as the leak login must then succeed. It is set on the leaking "
                         "login only: the same timeout would also close an application's pooled connections that sit "
                         "idle that long.")
                hold, last_end = float(self.ctx.scenario.fault.duration), ((self.limit() or 1) - 1) * plan.step_s + t
                d.append(f"The hold is {hold:g} s (NEEDS SIGN-OFF): the last leaked connection should end at about "
                         f"{last_end:g} s, so the leak is there for about {min(1.0, last_end / hold):.0%} of the hold, over "
                         "which the customers' TPS ratio is taken.")
        if plan.mode == "storm":
            pilot, cap = self._pilot or {}, int(detail.get("in_flight_cap") or 0)
            caps = [int(c) for c in detail.get("storm_caps") or [cap]]
            n = len(caps)
            best = pilot_rate_within(pilot, cap, processes=n, per_process=max(1, min(caps) - 1))
            if best is None:
                made = [(int(s.get("processes") or 1), int(s.get("per_process") or s.get("in_flight") or 0))
                        for s in pilot.get("steps") or []]
                raise PhaseAbort(f"invalid run: the storm runs {n} process(es) with at most {caps} attempts in flight "
                                 f"({cap} in all), and the pilot has no usable step with {n} process(es) and that few in "
                                 f"flight (its steps, processes x in flight each: {made}). Run `python -m "
                                 "resilience_tests.control.leak_pilot --env <profile>` again (it measures as many storm "
                                 "processes as the run uses)")
            k = int(best.get("per_process") or best["in_flight"])
            self._storm_max = {"rate_per_s": float(best["rate_per_s"]), "in_flight": best["in_flight"], "processes": n,
                               "per_process": k, "caps": caps, "cpu_busy_pct": best.get("cpu_busy_pct"),
                               "pilot_ms_per_login": pilot_ms_per_login(best),
                               "run_cap": cap, "storm_pids": detail.get("storm_pids"),
                               "pilot_max_rate_per_s": pilot.get("max_rate_per_s"),
                               "pilot_in_flight": pilot.get("in_flight")}
            self.ctx.facts["storm_max"] = self._storm_max
            cpus = detail.get("harness_cpus") or pilot.get("harness_cpus")
            d.append(f"Storm: levels {list(plan.storm_levels)} of {best['rate_per_s']} logins/s, the pilot's rate with "
                     f"{best['in_flight']} attempts in flight ({n} process{'es' if n > 1 else ''} x {k}; busiest pilot "
                     f"process CPU {best.get('cpu_busy_pct')}% of a core), as this run may have at most {cap} in flight "
                     f"(the pilot's best: {pilot.get('max_rate_per_s')} logins/s with {pilot.get('in_flight')}); "
                     f"{plan.storm_level_s:g} s each after {plan.storm_fill_s:g} s to fill the limit. The attempts are "
                     f"made by {n} harness process{'es' if n > 1 else ''} of their own (one per harness CPU but "
                     f"{CORES_KEPT}, as many as can each have a spare attempt in flight: {cpus} CPUs; at most {caps} in "
                     f"flight each, {k} at the pilot's rate; pids {detail.get('storm_pids')}), apart "
                     f"from the probe, samplers and log reader; each records its own CPU every second, and a level where "
                     f"one averaged {STORM_PROC_CPU_MAX_PCT:g}% of a core or more makes the run invalid, as does one where "
                     f"the workload driver's loop ran {DRIVER_LAG_MAX_S:g} s late or more (NEEDS SIGN-OFF): the harness, "
                     "not the database, may have been the limit.")
            measured = pilot.get("measured_wall")
            age = f", {(time.time() - float(measured)) / 3600:.1f} h before this run" if measured else ""
            d.append(f"The storm's 100% is the most {n} harness process{'es' if n > 1 else ''} could send with each one's "
                     f"own CPU under {PILOT_CPU_MAX_PCT:g}% of a core (the pilot on {pilot.get('harness_host')}, "
                     f"{pilot.get('harness_cpus')} CPUs{age}, measured once on a quiet database and reused while the "
                     "harness, its login software and the server's version and password method stay the same), not a "
                     "limit of the database: every attempt logs in fully before the role's limit refuses it, and that "
                     "costs the harness CPU too. The database was not driven to its own limit. A run whose storm "
                     f"logins cost the harness over {PILOT_COST_DROP_MAX:.0%} less CPU than the pilot's is invalid: the "
                     "pilot would then understate what the harness can send (NEEDS SIGN-OFF).")
        d.append(f"Back to normal (rto_to_slo_s): TPS >= {NORMAL_TPS_FRACTION:.0%} of the baseline and p99 <= "
                 f"{rto_decomposer.SLO_P99_MULTIPLIER:g}x for {rto_decomposer.SLO_SUSTAIN_S:g} s straight, counted from "
                 "the moment the leak was ended. Every threshold of this scenario is NEEDS SIGN-OFF (not a Framework row).")

    def run_invalid(self, measured: dict[str, Any]) -> str | None:
        """2c: the storm the run planned was not delivered -- a level missing, or one whose attempts
        stayed below RATE_REACHED of its target. That is the harness's shortfall, not the database's:
        the run is invalid. (A leak that could not fill its limit stays a failed fault_confirmed.)"""
        if self.plan.mode != "storm":
            return None
        harness = (self._storm_process_busy() or self._storm_processes_missing() or self._driver_lagged()
                   or self._pilot_understates())
        if harness:
            return harness
        if measured.get("fault_confirmed") is not False:
            return None
        c = self.ctx.facts.get("fault_confirmation") or {}
        limit = int(c.get("limit") or self.limit() or 0)
        if int(c.get("opened") or 0) < limit:
            return None
        reached = list(c.get("rate_reached") or [])
        return (f"invalid run: the storm was not delivered as planned ({c.get('levels')} of "
                f"{len(self.plan.storm_levels)} levels ran; share of each level's target reached: {reached}, at least "
                f"{RATE_REACHED:.0%} needed), so this run says nothing about the database; its measures are kept as "
                "evidence")

    def _storm_process_busy(self) -> str | None:
        """2c: a level the storm process could not be shown to have delivered with room to spare -- its
        own CPU averaged STORM_PROC_CPU_MAX_PCT of a core or more, or was not recorded. Its timings then
        may be the harness's, not the database's."""
        table = self.ctx.facts.get("storm_levels")
        if not table:
            return None                      # no level ran: fault_confirmed says so
        busy = [f"level {lv['level']}: {lv.get('storm_proc_cpu_pct_mean')}%" for lv in table
                if not isinstance(lv.get("storm_proc_cpu_pct_mean"), (int, float))
                or lv["storm_proc_cpu_pct_mean"] >= STORM_PROC_CPU_MAX_PCT]
        if not busy:
            return None
        return (f"invalid run: a storm process was busy or not measured ({'; '.join(busy)} of a core, the busiest "
                f"process's mean; limit {STORM_PROC_CPU_MAX_PCT:g}%), so the harness may have been the limit; this run "
                "says nothing about the database; its measures are kept as evidence")

    def _storm_processes_missing(self) -> str | None:
        """2c: a level that did not run on every storm process -- its target would then be only part of
        the planned rate, and reaching it would say nothing."""
        n = int((self._storm_max or {}).get("processes") or 1)
        short = [f"level {lv['level']}: {lv.get('storm_processes')}" for lv in self.ctx.facts.get("storm_levels") or []
                 if lv.get("storm_processes") is not None and int(lv["storm_processes"]) < n]
        if not short:
            return None
        return (f"invalid run: a storm level ran on fewer than its {n} storm processes ({'; '.join(short)}), so its "
                "planned rate was not sent; this run says nothing about the database; its measures are kept as evidence")

    def _pilot_understates(self) -> str | None:
        """2c: the top level's storm logins cost the harness clearly less CPU than the pilot's did -- the
        harness got faster since (new software, other hardware, quieter neighbours, another password
        method), so the saved pilot understates what it can send and the storm was weaker than it should
        be. (Costlier logins are not judged here: a storm that falls short of its rate is caught by
        RATE_REACHED.) Not comparable (no CPU per login) is invalid too."""
        table = self.ctx.facts.get("storm_levels") or []
        pilot_ms = (self._storm_max or {}).get("pilot_ms_per_login")
        if not table or pilot_ms is None:
            return None
        run_ms = table[-1].get("storm_cpu_ms_per_login")
        self.ctx.facts["storm_login_cost"] = {"pilot_ms": pilot_ms, "run_ms": run_ms,
                                              "ratio": None if run_ms is None else round(run_ms / pilot_ms, 3)}
        if run_ms is None:
            return ("invalid run: the storm's CPU per login at the top level could not be worked out, so the saved "
                    "pilot cannot be shown to still hold; its measures are kept as evidence")
        if run_ms >= (1 - PILOT_COST_DROP_MAX) * pilot_ms:
            return None
        return (f"invalid run: the storm logins cost the harness {run_ms} ms of CPU each at the top level against "
                f"{pilot_ms} ms in the pilot (more than {PILOT_COST_DROP_MAX:.0%} less): the harness can now send more "
                "than the pilot measured, so this storm was weaker than its 100% should be. Run `python -m "
                "resilience_tests.control.leak_pilot --env <profile>` again; its measures are kept as evidence")

    def _driver_lagged(self) -> str | None:
        """2c: a level where the workload driver's event loop ran DRIVER_LAG_MAX_S late or more (or, when
        the workload reports its load at all, was not seen). Latency counts from each transaction's
        planned start, so a late driver adds its delay to the customers' p99 -- the harness host, shared
        with the storm processes, not the database, would then be what slowed them."""
        table = self.ctx.facts.get("storm_levels") or []
        if not table or self.ctx.facts.get("storm_driver_load") != "reported":
            return None
        late = [f"level {lv['level']}: {lv.get('driver_loop_lag_max_s')} s" for lv in table
                if not isinstance(lv.get("driver_loop_lag_max_s"), (int, float))
                or lv["driver_loop_lag_max_s"] >= DRIVER_LAG_MAX_S]
        if not late:
            return None
        return (f"invalid run: the workload driver's event loop ran late or was not measured ({'; '.join(late)}; limit "
                f"{DRIVER_LAG_MAX_S:g} s, NEEDS SIGN-OFF): the harness host, shared with the storm processes, may have "
                "slowed the customers; this run says nothing about the database; its measures are kept as evidence")

    # --- validate --------------------------------------------------------------------------------

    def _not(self, name: str, why: str) -> dict[str, Any]:
        self.ctx.not_measured[name] = why
        return {name: NOT_MEASURED}

    def _hold_bounds(self) -> tuple[int, int] | None:
        hold = self.ctx.facts.get("hold") or {}
        start, end = hold.get("start_mono_ns"), hold.get("end_mono_ns")
        return (int(start), int(end)) if start and end else None

    async def measure(self, events: list[Any]) -> dict[str, Any]:
        ctx, plan = self.ctx, self.plan
        m: dict[str, Any] = {}
        if plan.mode != "storm":
            m.update(await super().measure(events))           # oltp_tps_ratio, oltp_p99_ratio over the hold
        try:
            state = await ctx.adapter.leak_state()
        except Exception as exc:  # noqa: BLE001 -- recorded; what needs it is not measured
            state = {"started": False, "error": f"{type(exc).__name__}: {exc}"}
        ctx.facts["connection_leak"] = {k: v for k, v in state.items() if k != "samples"}
        t0, hold = ctx.t0_ns, self._hold_bounds()
        samples = [e.data for e in events if e.source == SOURCE and e.kind == "sample"
                   and t0 is not None and hold is not None and t0 <= e.t_mono_ns <= hold[1]]
        m.update(self._slots(samples))
        m.update(self._probe(events))
        ok, why = culprit_visible(samples, (self._observed or {}).get("leak_login"),
                                  needs_blocker=plan.mode == "open_transactions" and plan.warehouse == "active")
        m.update({"culprit_visible": ok} if ok or samples else self._not("culprit_visible", why or "no sample"))
        if not ok and why:
            ctx.facts["culprit_not_visible"] = why
        if plan.mode == "idle":
            m.update(self._refusals(*refusals(list(state.get("attempts") or []))))
            m.update(self._idle_ended(state, events))
        elif plan.mode == "storm":
            m.update(self._refusals(*storm_refusals(list((state.get("storm") or {}).get("levels") or []))))
            m.update(self._storm(events, state))
        else:
            m.update(await self._leaked(state, events))
            m.update(self._clerks(state))
        m.update(self._crash_restarts(events))
        m.update(self._writer_gap(events))
        m.update(await self._role_unchanged())
        m.update(await self._leftovers())
        return m

    def _slots(self, samples: list[dict[str, Any]]) -> dict[str, Any]:
        figures = slot_figures(samples, self.limit())
        if not figures:
            why = "no slot sample was taken while the leak ran"
            return {**self._not("leak_sessions_max", why), **self._not("free_slots_min", why),
                    **self._not("leak_over_limit", why), **self._not("clerks_blocked_max", why),
                    **self._not("clerks_waiting_max", why)}
        if "clerks_waiting_max" not in figures:
            figures.update(self._not("clerks_waiting_max", "the samples carry no count of the sessions waiting "
                                                           "behind the leak"))
        return figures

    def _refusals(self, refused: int, wrong: int, slowest: float | None) -> dict[str, Any]:
        out: dict[str, Any] = {"leak_refusals": refused, "leak_refusals_wrong": wrong}
        out.update({"leak_refusal_max_s": round(slowest, 4)} if slowest is not None
                   else self._not("leak_refusal_max_s", "no login attempt of the leak was refused"))
        return out

    def _probe(self, events: list[Any]) -> dict[str, Any]:
        """The other module's new connections: refused or slow from the fault's start to the end, and
        their p99 against the baseline's."""
        probes = [e for e in events if e.source == SOURCE and e.kind == "probe"]
        t0, b = self.ctx.t0_ns, self._baseline_ns
        after = [e.data for e in probes if t0 is not None and e.t_mono_ns >= t0]
        base = [float(e.data["connect_s"]) for e in probes if b.get("start") is not None and b.get("end") is not None
                and b["start"] <= e.t_mono_ns <= b["end"] and e.data.get("ok")]
        self.ctx.facts["leak_probe"] = {"baseline": len(base), "after_fault": len(after),
                                        "refused": [p for p in after if not p.get("ok")][:20]}
        if not after:
            why = "the probe made no connection after the fault started"
            return {**self._not("probe_refusals", why), **self._not("probe_connect_max_s", why),
                    **self._not("probe_connect_p99_ratio", why)}
        out: dict[str, Any] = {"probe_refusals": sum(1 for p in after if not p.get("ok")),
                               "probe_connect_max_s": round_up(max(float(p.get("connect_s") or 0) for p in after))}
        ok_after = [float(p["connect_s"]) for p in after if p.get("ok")]
        base_p99, after_p99 = p99(base), p99(ok_after)
        if len(base) < PROBE_BASELINE_MIN or not base_p99:
            out.update(self._not("probe_connect_p99_ratio", f"{len(base)} probe connections in the baseline, fewer "
                                                            f"than {PROBE_BASELINE_MIN}"))
        elif after_p99 is None:
            out.update(self._not("probe_connect_p99_ratio", "no probe connection succeeded after the fault started"))
        else:
            self.ctx.facts["leak_probe"].update(baseline_p99_s=round(base_p99, 6), after_p99_s=round(after_p99, 6))
            out["probe_connect_p99_ratio"] = round_up(after_p99 / base_p99)
        return out

    def _idle_ended(self, state: dict[str, Any], events: list[Any]) -> dict[str, Any]:
        """2a: the database ended every leaked idle connection itself, in the window around its
        idle-session timeout, for that reason (its log line); and a new login of the leak got in."""
        ctx, plan = self.ctx, self.plan
        timeout = idle_session_timeout_s(self._observed)
        names = ("idle_ended_by_db", "idle_relogin_ok", "idle_end_min_s", "idle_end_max_s")
        if timeout is None:
            ctx.facts["idle_not_applicable"] = ctx.facts.get("idle_timeout_off") or "no idle-session timeout"
            return {n: NOT_APPLICABLE for n in names}
        leaked = list(state.get("leaked") or [])
        if not leaked:
            return {k: v for n in names for k, v in self._not(n, "no leak connection opened").items()}
        figures = idle_endings(leaked, timeout, plan.idle_end_early_s, plan.idle_end_late_s)
        patterns = [re.compile(p) for p in ctx.adapter.idle_session_timeout_log_patterns()]
        t0 = ctx.t0_ns or 0
        lines = [e for e in events if e.kind == "log_line" and e.t_mono_ns >= t0
                 and any(p.search(e.data.get("line", "")) for p in patterns)]
        figures["log_lines"] = len(lines)
        ctx.facts["idle_endings"] = figures
        out: dict[str, Any] = {}
        if figures["all_ended"]:
            out.update(idle_end_min_s=figures["life_min_s"], idle_end_max_s=figures["life_max_s"])
        else:
            why = "a leaked connection's end was not recorded"
            out.update({**self._not("idle_end_min_s", why), **self._not("idle_end_max_s", why)})
        if not patterns or not any(e.kind == "log_line" for e in events):
            out.update(self._not("idle_ended_by_db", "the engine's log did not reach the harness (or this engine names "
                                                     "no idle-session timeout line), so why the connections ended "
                                                     "cannot be shown"))
        else:
            out["idle_ended_by_db"] = figures["in_window"] == len(leaked) and len(lines) >= len(leaked)
        relogin = state.get("relogin") or {}
        if not relogin.get("outcome"):
            why = (ctx.facts.get("idle_relogin") or {}).get("error") or "no new login was made after the leak's end"
            out.update(self._not("idle_relogin_ok", why))
        else:
            out["idle_relogin_ok"] = relogin["outcome"] == "opened"
        return out

    async def _leaked(self, state: dict[str, Any], events: list[Any]) -> dict[str, Any]:
        """2b / 2d: the database ended every leaked transaction itself, in time, and undid it."""
        ctx, plan = self.ctx, self.plan
        leaked = list(state.get("leaked") or [])
        timeout = leak_timeout_s(self._observed)
        out: dict[str, Any] = {}
        ends = [(r["gone_mono_ns"] - r["idle_mono_ns"]) / 1e9 for r in leaked
                if r.get("gone_mono_ns") and r.get("idle_mono_ns")]
        out.update({"leaked_end_max_s": round(max(ends), 3)} if ends and len(ends) == len(leaked)
                   else self._not("leaked_end_max_s", "a leaked session's end was not recorded"))
        name = "leaked_ended_by_db"
        if not leaked:
            out.update(self._not(name, "no leaked transaction was opened"))
        elif timeout is None:
            ctx.facts["leaked_not_applicable"] = ctx.facts.get("leak_timeout_off") or "no idle-in-transaction timeout"
            out[name] = NOT_APPLICABLE
        else:
            in_time = [r for r in leaked if r.get("ended_by") == "server" and r.get("gone_mono_ns")
                       and (r["gone_mono_ns"] - r["idle_mono_ns"]) / 1e9 <= timeout + plan.wait_grace_s]
            patterns = [re.compile(p) for p in ctx.adapter.idle_timeout_log_patterns()]
            t0 = ctx.t0_ns or 0
            logs = [e for e in events if e.kind == "log_line" and e.t_mono_ns >= t0]
            lines = [e for e in logs if any(p.search(e.data.get("line", "")) for p in patterns)]
            ctx.facts["leaked_endings"] = {"in_time": len(in_time), "sessions": len(leaked), "timeout_s": timeout,
                                           "log_lines": len(lines), "by": [r.get("ended_by") for r in leaked]}
            if not patterns or not any(e.kind == "log_line" for e in events):
                out.update(self._not(name, "the engine's log did not reach the harness (or this engine names no "
                                           "idle-timeout line), so why the sessions ended cannot be shown"))
            else:
                out[name] = len(in_time) == len(leaked) and len(lines) >= len(leaked)
        xids = [str(r["xid"]) for r in leaked if r.get("xid")]
        name = "leaked_rolled_back"
        try:
            status = await ctx.adapter.leaked_xact_status(xids) if xids else {}
        except Exception as exc:  # noqa: BLE001
            status, err = {}, f"{type(exc).__name__}: {exc}"
            ctx.facts["leaked_status_error"] = err
        ctx.facts["leaked_status"] = status
        if not xids or len(xids) != len(leaked):
            out.update(self._not(name, "the leaked transactions' ids were not recorded"))
        elif any(status.get(x) is None for x in xids):
            out.update(self._not(name, "the database gave no status for a leaked transaction id"))
        else:
            out[name] = all(status[x] == "aborted" for x in xids)
        return out

    def _clerks(self, state: dict[str, Any]) -> dict[str, Any]:
        """2b / 2d from the journals: the locked warehouse's clerks resumed in time (2b); the other
        warehouses' rate against the control run (2b); the control's rate stored (2d)."""
        ctx, plan = self.ctx, self.plan
        out: dict[str, Any] = {}
        held = self._held
        if held is not None:
            out["customer_timeouts"] = int(held.indeterminate)
        hold, t0 = ctx.facts.get("hold") or {}, ctx.t0_ns
        layout = ctx.facts.get("leak_layout") or {}
        warehouse, active = state.get("warehouse") or layout.get("warehouse"), int(layout.get("active_warehouses") or 0)
        timeout = leak_timeout_s(self._observed)
        names = (["w_clerks_resumed_s", "w_clerks_resumed", "other_clerks_rate_vs_control"] if plan.warehouse == "active"
                 else ["control_rate_recorded"])
        if not hold.get("start_wall_s") or t0 is None or not hold.get("start_mono_ns") or warehouse is None:
            return {**out, **{k: v for n in names for k, v in self._not(n, "the hold or the warehouse was not recorded").items()}}
        leak_wall = float(hold["start_wall_s"]) - (int(hold["start_mono_ns"]) - t0) / 1e9
        window_s = timeout or float(ctx.scenario.fault.duration)
        try:
            started, acked = journal_index(ctx.run_dir, leak_wall - JOURNAL_LOOKBACK_S)
        except Exception as exc:  # noqa: BLE001 -- unreadable journals: not measured
            why = f"the workload's journals could not be read: {type(exc).__name__}: {exc}"
            return {**out, **{k: v for n in names for k, v in self._not(n, why).items()}}
        if not acked:
            why = "no New-Order or Payment acknowledgement was journalled around the leak"
            return {**out, **{k: v for n in names for k, v in self._not(n, why).items()}}
        rates = warehouse_rates(acked, leak_wall, leak_wall + window_s)
        others = [w for w in range(1, active + 1) if w != warehouse]
        per_wh = sum(rates.get(w, 0.0) for w in others) / len(others) if others else None
        ctx.facts["leak_rates"] = {"window_s": window_s, "warehouse": warehouse,
                                   "rates": {str(w): round(r, 3) for w, r in sorted(rates.items())},
                                   "others_per_warehouse": None if per_wh is None else round(per_wh, 3)}
        if plan.warehouse == "unused":
            if per_wh is None:
                return {**out, **self._not("control_rate_recorded", "no active warehouse to measure")}
            record = {"run_id": ctx.run_dir.name, "warehouse": warehouse, "active_warehouses": active,
                      "rate_tps": self.planned_rate(), "window_s": window_s,
                      "rate_per_warehouse": round(per_wh, 4), "recorded_wall": time.time()}
            path = self._control_path()
            try:
                data = read_json(path)
                data[ctx.node.name] = record
                path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
            except OSError as exc:
                return {**out, **self._not("control_rate_recorded", f"the control result could not be written: {exc}")}
            ctx.facts["leak_control"] = record
            return {**out, "control_rate_recorded": True}
        resumed = resumed_after_s(started, acked, int(warehouse), leak_wall)
        if resumed is None:
            out["w_clerks_resumed_s"] = NOT_MEASURED
            ctx.not_measured["w_clerks_resumed_s"] = "no New-Order or Payment of the locked warehouse committed after the leak began"
            out["w_clerks_resumed"] = False
        else:
            out["w_clerks_resumed_s"] = resumed
            out["w_clerks_resumed"] = (NOT_APPLICABLE if timeout is None
                                       else resumed <= timeout + plan.wait_grace_s)
        control = read_json(self._control_path()).get(ctx.node.name)
        ctx.facts["leak_control"] = control
        if control and control.get("recorded_wall"):      # evidence: a control from long ago saw other data
            ctx.facts["leak_control_age_h"] = round((time.time() - float(control["recorded_wall"])) / 3600, 1)
        rate = self.planned_rate()
        if not control:
            out.update(self._not("other_clerks_rate_vs_control", f"no control run (NL-N-I02d) recorded for "
                                                                 f"{ctx.node.name} in {self._control_path()}"))
        elif (int(control.get("active_warehouses") or 0) != active or not rate or not control.get("rate_tps")
              or abs(float(control["rate_tps"]) - rate) > 0.01 * rate):
            out.update(self._not("other_clerks_rate_vs_control",
                                 f"the control run had another layout or rate ({control.get('active_warehouses')} active "
                                 f"warehouses, {control.get('rate_tps')} TPS; this run {active}, {rate}): run NL-N-I02d again"))
        elif per_wh is None or not control.get("rate_per_warehouse"):
            out.update(self._not("other_clerks_rate_vs_control", "no other warehouse's rate to compare"))
        else:
            out["other_clerks_rate_vs_control"] = round(per_wh / float(control["rate_per_warehouse"]), 4)
        return out

    def _storm(self, events: list[Any], state: dict[str, Any]) -> dict[str, Any]:
        """2c per level: the customers' TPS and p99 against the baseline, the attempt rate reached, and
        the target's extra CPU per 1,000 refusals (evidence)."""
        ctx = self.ctx
        out: dict[str, Any] = {}
        levels = list((state.get("storm") or {}).get("levels") or [])
        reached = confirm_leak(state, self.plan).get("rate_reached") or []
        cores = as_int((self._observed or {}).get("cpu_cores"))
        b = self._baseline_ns
        busy_base = self._busy(events, b.get("start"), b.get("end"))
        driver = [e for e in events if e.source == "workload" and e.kind == "driver_load"]
        ctx.facts["storm_driver_load"] = "reported" if driver else "not reported by this workload: not checked"
        table: list[dict[str, Any]] = []
        tps, p99s = [], []
        for i, lv in enumerate(self._levels):
            ratios, why = load_ratios(lv["load"], ctx.baseline)
            ctx.not_measured.update({f"level {i} {k}": v for k, v in why.items()})
            tps.append(ratios.get("oltp_tps_ratio"))
            p99s.append(ratios.get("oltp_p99_ratio"))
            counters = levels[i] if i < len(levels) else {}
            refused = sum((counters.get("refused") or {}).values())
            busy = self._busy(events, lv["start_mono_ns"], lv["end_mono_ns"])
            cpu = None
            if busy is not None and busy_base is not None and cores and refused:
                extra = max(0.0, busy - busy_base) / 100 * cores * (lv["end_mono_ns"] - lv["start_mono_ns"]) / 1e9
                cpu = round(extra / refused * 1000, 3)
            started = int(counters.get("started") or 0)
            table.append({"level": i, "share": lv["share"], "rate_target": lv["rate_target"],
                          "rate_reached": reached[i] if i < len(reached) else None, "refused": refused,
                          "dropped": counters.get("skipped"), "late_max_s": counters.get("late_max_s"),
                          "late_mean_ms": (round(float(counters.get("late_sum_s") or 0.0) / started * 1000, 2)
                                           if started else None),
                          "tps": lv["load"].tps, "p99_ms": lv["load"].p99_ms, "tps_ratio": ratios.get("oltp_tps_ratio"),
                          "p99_ratio": ratios.get("oltp_p99_ratio"), **percentile_ratios(lv["load"], ctx.baseline),
                          "cpu_s_per_1000": cpu,
                          "target_cpu_busy_pct": None if busy is None else round(busy, 1),
                          "storm_processes": counters.get("processes"),
                          "storm_proc_cpu_pct_mean": counters.get("proc_cpu_pct_mean"),
                          "storm_proc_cpu_pct_max": counters.get("proc_cpu_pct_max"),
                          "storm_proc_cpu_pct_each": counters.get("proc_cpu_pct_each"),
                          "storm_loop_lag_max_s": counters.get("loop_lag_max_s"),
                          "storm_cpu_ms_per_login": run_ms_per_login(
                              counters.get("proc_cpu_pct_each"), (lv["end_mono_ns"] - lv["start_mono_ns"]) / 1e9,
                              int(counters.get("attempts") or 0)),
                          **driver_figures(driver, lv["start_mono_ns"], lv["end_mono_ns"])})
        ctx.facts["storm_levels"] = table
        storm = state.get("storm") or {}
        ctx.facts["storm_process"] = {"pids": storm.get("pids"), "caps": storm.get("caps"),
                                      "load": list(storm.get("load") or []),
                                      **({"error": storm["error"]} if storm.get("error") else {})}
        if not table or any(not isinstance(v, (int, float)) for v in tps):
            out.update(self._not("storm_tps_ratio_min", "a storm level has no TPS ratio"))
        else:
            out["storm_tps_ratio_min"] = min(tps)
        if not table or any(not isinstance(v, (int, float)) for v in p99s):
            out.update(self._not("storm_p99_ratio_max", "a storm level has no p99 ratio"))
        else:
            out["storm_p99_ratio_max"] = max(p99s)
        got = [r for r in reached if r is not None]
        out.update({"storm_rate_reached_min": min(got)} if got else self._not("storm_rate_reached_min", "no level ran"))
        top = table[-1]["cpu_s_per_1000"] if table else None
        out.update({"storm_cpu_s_per_1000": top} if top is not None
                   else self._not("storm_cpu_s_per_1000", "the target's CPU, its cores or the refusals were not recorded"))
        return out

    @staticmethod
    def _busy(events: list[Any], start: int | None, end: int | None) -> float | None:
        """The target host's mean CPU busy % between two moments (host samples)."""
        if start is None or end is None:
            return None
        idle = [float(e.data["id"]) for e in events if e.source == "host_stats" and e.kind == "sample"
                and start <= e.t_mono_ns <= end and isinstance(e.data.get("id"), (int, float))]
        return 100.0 - sum(idle) / len(idle) if idle else None

    def _crash_restarts(self, events: list[Any]) -> dict[str, Any]:
        """Server processes that crashed and made the server restart every session, from the engine's
        own log after the fault started (as NL-N-I01 and NL-N-I03 count them)."""
        name = "server_crash_restarts"
        patterns = [re.compile(p) for p in self.ctx.adapter.crash_restart_log_patterns()]
        t0 = self.ctx.t0_ns
        if not patterns or t0 is None:
            return self._not(name, "this engine names no crash-restart log lines" if not patterns
                             else "the fault's start (T0) was not recorded")
        if not any(e.kind == "log_line" for e in events):
            return self._not(name, "no line of the engine's log reached the harness during the run")
        hits = [e.data.get("line", "") for e in events if e.kind == "log_line" and e.t_mono_ns > t0
                and any(p.search(e.data.get("line", "")) for p in patterns)]
        if hits:
            self.ctx.facts["crash_restart_lines"] = hits[:20]
        return {name: len(hits)}

    def _writer_gap(self, events: list[Any]) -> dict[str, Any]:
        """The longest gap between the write prober's successful writes around the hold."""
        name = "writer_max_gap_s"
        bounds = self._hold_bounds()
        if bounds is None:
            return self._not(name, "the hold window was not recorded")
        since, until = bounds[0] - int(WRITE_GAP_EDGE_S * 1e9), bounds[1] + int(WRITE_GAP_EDGE_S * 1e9)
        ok = sorted(e.t_mono_ns for e in events
                    if e.kind == "write_probe" and e.data.get("ok") and since <= e.t_mono_ns <= until)
        if len(ok) < 2:
            return self._not(name, "the write prober recorded fewer than two successful writes around the hold")
        return {name: round(max(b - a for a, b in zip(ok, ok[1:])) / 1e9, 3)}

    async def _role_unchanged(self) -> dict[str, Any]:
        name = "role_settings_unchanged"
        before = self._observed or {}
        try:
            after = await self.ctx.adapter.observe_leak_settings(login=self.plan.login)
        except Exception as exc:  # noqa: BLE001
            return self._not(name, f"the leak login's settings could not be read again: {type(exc).__name__}: {exc}")
        if not before:
            return self._not(name, "the leak login's settings were not read at init")
        changed = {k: {"before": before.get(k), "after": after.get(k)} for k in ROLE_KEYS if before.get(k) != after.get(k)}
        if changed:
            self.ctx.facts["role_settings_changed"] = changed
        return {name: not changed}

    async def _leftovers(self) -> dict[str, Any]:
        ctx = self.ctx
        try:
            ctx.facts["leak_revert"] = await ctx.adapter.revert_leak()
        except Exception as exc:  # noqa: BLE001 -- what is left is read back below either way
            ctx.facts["leak_revert"] = {"error": f"{type(exc).__name__}: {exc}"}
        try:
            left = await ctx.adapter.leak_leftovers()
        except Exception as exc:  # noqa: BLE001
            return self._not("leak_sessions_left", f"what the leak left could not be read: {type(exc).__name__}: {exc}")
        return {"leak_sessions_left": int(left.get("sessions") or 0)}

    # --- report ----------------------------------------------------------------------------------

    @classmethod
    def summary_lines(cls, r: dict[str, Any]) -> list[str]:
        facts = r.get("facts") or {}
        state = facts.get("connection_leak")
        if not state:
            return []
        m = r.get("measured") or {}
        budget = facts.get("leak_budget") or {}
        probe = facts.get("leak_probe") or {}
        lines = ["", f"connection leak ({(r.get('scenario') or {}).get('id') or 'NL-N-I02'}, mode {state.get('mode')}):",
                 f"  slots: {budget.get('usable')} usable, {budget.get('in_use')} in use before the fault, leak limit "
                 f"{budget.get('leak_limit')}, free once the leak is full {budget.get('free_after_leak')} (at least "
                 f"{budget.get('free_slots_min')}); fewest free during the fault {m.get('free_slots_min')}",
                 f"  leak: {state.get('opened')} connections opened (limit {state.get('limit')}), most at once "
                 f"{m.get('leak_sessions_max')}, samples above the limit {m.get('leak_over_limit')}; confirmed: "
                 f"{m.get('fault_confirmed')}; culprit visible: {m.get('culprit_visible')}"
                 + (f" ({facts['culprit_not_visible']})" if facts.get("culprit_not_visible") else ""),
                 f"  the other module (probe): {probe.get('after_fault')} new connections after the fault, refused "
                 f"{m.get('probe_refusals')}, slowest {m.get('probe_connect_max_s')} s, p99 {probe.get('after_p99_s')} s vs "
                 f"baseline {probe.get('baseline_p99_s')} s (ratio {m.get('probe_connect_p99_ratio')})"]
        if "leak_refusals" in m:
            lines.append(f"  refusals: {m.get('leak_refusals')}, wrong (not the role's limit, or no answer) "
                         f"{m.get('leak_refusals_wrong')}, slowest {m.get('leak_refusal_max_s')} s")
        if state.get("mode") == "idle" and "idle_ended_by_db" in m:
            e, relogin = facts.get("idle_endings") or {}, state.get("relogin") or {}
            lines.append(f"  idle-session timeout {e.get('timeout_s')} s: ended by the database in its window "
                         f"{e.get('window_s')} {e.get('in_window')} of {e.get('sessions')} (by {e.get('by')}, log lines "
                         f"{e.get('log_lines')}), lives {m.get('idle_end_min_s')}-{m.get('idle_end_max_s')} s -> "
                         f"{m.get('idle_ended_by_db')}; new login afterwards {relogin.get('outcome')} "
                         f"{relogin.get('kind') or ''}-> {m.get('idle_relogin_ok')}"
                         + (f"; {facts['idle_not_applicable']}" if facts.get("idle_not_applicable") else ""))
        if state.get("mode") == "open_transactions":
            endings = facts.get("leaked_endings") or {}
            rates = facts.get("leak_rates") or {}
            lines.append(f"  leaked transactions on warehouse {state.get('warehouse')}: {len(state.get('leaked') or [])}; "
                         f"ended by the database in time {endings.get('in_time')} (timeout {endings.get('timeout_s')} s, "
                         f"log lines {endings.get('log_lines')}), slowest end {m.get('leaked_end_max_s')} s -> ended by db "
                         f"{m.get('leaked_ended_by_db')}; rolled back {m.get('leaked_rolled_back')} "
                         f"({', '.join(sorted(set((facts.get('leaked_status') or {}).values()))) or '-'})"
                         + (f"; {facts['leaked_not_applicable']}" if facts.get("leaked_not_applicable") else ""))
            control = facts.get("leak_control") or {}
            common = (f"  clerks: most waiting behind the leak at once {m.get('clerks_waiting_max')} "
                      f"({m.get('clerks_blocked_max')} of them directly on a leaked session); time-outs "
                      f"{m.get('customer_timeouts')}; New-Order+Payment per s by warehouse {rates.get('rates')} over "
                      f"{rates.get('window_s')} s")
            if "control_rate_recorded" in m:          # 2d, the control run: no locked warehouse, nothing to compare
                lines.append(common + f"; control stored {m.get('control_rate_recorded')}")
            else:
                lines.append(common + f"; locked warehouse resumed after {m.get('w_clerks_resumed_s')} s "
                             f"({m.get('w_clerks_resumed')}); others vs control {m.get('other_clerks_rate_vs_control')}"
                             + (f" (control {control.get('run_id')}, {facts['leak_control_age_h']} h old)"
                                if facts.get("leak_control_age_h") is not None else ""))
        for lv in facts.get("storm_levels") or []:
            lines.append(f"  storm level {lv['level']} ({lv['share']:g} x the 100% rate = {lv['rate_target']}/s): reached "
                         f"{lv['rate_reached']}, dropped {lv.get('dropped')}, attempts late by mean "
                         f"{lv.get('late_mean_ms')} ms max {lv.get('late_max_s')} s, refused {lv['refused']}, "
                         f"customers TPS ratio {lv['tps_ratio']} p99 ratio {lv['p99_ratio']} (p50 ratio "
                         f"{lv.get('p50_ratio')}, p95 ratio {lv.get('p95_ratio')}), target CPU "
                         f"{lv['target_cpu_busy_pct']}%, CPU s per 1,000 refusals "
                         f"{lv['cpu_s_per_1000']}; {lv.get('storm_processes')} storm process(es), the busiest's CPU mean "
                         f"{lv.get('storm_proc_cpu_pct_mean')}% max {lv.get('storm_proc_cpu_pct_max')}% of a core (each: "
                         f"{lv.get('storm_proc_cpu_pct_each')}; {lv.get('storm_cpu_ms_per_login')} ms of CPU per login), "
                         f"loops late by at most {lv.get('storm_loop_lag_max_s')} s; "
                         f"workload driver loop late by at most {lv.get('driver_loop_lag_max_s')} s, CPU share max "
                         f"{lv.get('driver_cpu_share_max')}")
        cost = facts.get("storm_login_cost")
        if cost:
            lines.append(f"  storm CPU per login at the top level: {cost.get('run_ms')} ms against {cost.get('pilot_ms')} ms in "
                         f"the pilot (ratio {cost.get('ratio')}; below {1 - PILOT_COST_DROP_MAX:g} the pilot is out of date)")
        if facts.get("storm_levels") and facts.get("storm_driver_load") not in (None, "reported"):
            lines.append(f"  workload driver load: {facts['storm_driver_load']}")
        lines.append(f"  customers: TPS ratio {m.get('oltp_tps_ratio')}  p99 ratio {m.get('oltp_p99_ratio')}  connections "
                     f"dropped {m.get('dropped_connections')}  reconnects failed {m.get('connect_failures')}  back to "
                     f"normal {m.get('rto_to_slo_s')} s  write prober longest gap {m.get('writer_max_gap_s')} s  left: "
                     f"{m.get('leak_sessions_left')} leak sessions")
        return lines
