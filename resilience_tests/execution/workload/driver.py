"""Custom workload driver (Arch §6.1): used by every RPO-measuring scenario, because
transaction markers need application-level logic a generic load tool cannot express.

Engine-agnostic: it drives the target through the adapter interface (Arch §8) and never sees
a connection, a statement or an engine exception.

Profile `oltp_write_heavy` with transaction_markers: every transaction is exactly the
marker transaction of Arch §6.2 (BEGIN; INSERT marker; COMMIT). The driver keeps running
through the fault -- reconnecting as the target returns -- so post-recovery throughput
(T_warm / RTO-to-SLO) is measured by the same load.

Every second it emits a `sample` event (committed TPS, p50/p95/p99 latency over EVERY attempt,
committed or not, errors,
connection drops, reconnects, failed connection attempts) on the harness clock.
Per-transaction evidence lives in the marker journals, not the event stream.

The driver is the measuring instrument. If it cannot keep its evidence -- a marker journal
write fails, or a worker dies unexpectedly -- it records the failure in `failure` and stops;
the orchestrator aborts the run rather than evaluate incomplete evidence.
"""

from __future__ import annotations

import asyncio
import math
import random
import time
from dataclasses import dataclass

from catalog.schema import Workload
from resilience_tests.adapters.base import BaseDatabaseAdapter, Capability, DatabaseSession, TransactionOutcome
from resilience_tests.execution.workload import contract
from resilience_tests.execution.workload.histogram import latency_histogram
from resilience_tests.execution.workload.history_writer import HistoryWriter
from resilience_tests.execution.workload.markers import MarkerJournals
from resilience_tests.observability.event_stream import EventStream

SAMPLE_INTERVAL_S = 1.0
# One transaction in CHURN_REPLACE_EVERY replaces its row rather than updating it.
CHURN_REPLACE_EVERY = 10

CONNECT_TIMEOUT_S = 2.0
RECONNECT_PAUSE_S = 0.2
# The custom marker workload (this driver) abandons a transaction after this long.
TXN_TIMEOUT_S = 10.0
# The TPC-C workload's clerks (tpcc/engine.py, the common workload) abandon a transaction after
# this long: clearly longer than the longest wait a scenario is designed to cause, so the wait is
# measured, not cut off (NL-N-I03b's lock queue lasts ~60 s; NL-N-I02b's leaked locks 60 s). A
# longer wait (NL-N-I03c's rewrite may run up to its 1200 s cap) is still cut at this bound.
# NEEDS SIGN-OFF. The journal margins in attached.py are derived from it.
TPCC_TXN_TIMEOUT_S = 120.0
# After its time-out, how long a TPC-C clerk waits for the server to confirm it stopped the
# abandoned statement (session.abandon) before cutting the connection.
CANCEL_WAIT_S = 2.0
# Elle list-append keys (Arch §10.3). Transactions draw from a window of ELLE_KEYS keys that
# moves on every ELLE_TXNS_PER_WINDOW transactions: few enough keys that concurrent
# transactions genuinely contend (no contention, no dependency edges, nothing to check), and
# short enough lists that the checker's cost stays bounded over a long run.
ELLE_KEYS = 32
ELLE_TXNS_PER_WINDOW = 4_000


class UnsupportedWorkload(ValueError):
    pass


class RateLimiter:
    """Paces starts at `rate` per second across all workers (single event loop, no lock).

    acquire() returns the transaction's intended start: the moment the fixed-rate schedule gave
    it. By default a slot missed while every worker was busy is dropped (the schedule restarts
    from now), so the intended start is never in the past. With `keep_schedule` the schedule is
    kept: slots missed during a stall are handed out as soon as workers are free, and their
    intended start is when they were due -- the time a stall kept them from starting is then
    part of their latency (Scenario 3 document: "latency is measured from when the transaction
    should have started, so stalls are not hidden")."""

    def __init__(self, rate: float | None, *, keep_schedule: bool = False) -> None:
        self.interval = 1.0 / rate if rate else 0.0
        self.keep_schedule = keep_schedule
        self._next = time.monotonic()

    async def acquire(self) -> float:
        now = time.monotonic()
        if not self.interval:
            return now
        slot = self._next if self.keep_schedule else max(now, self._next)
        self._next = slot + self.interval
        if slot > now:
            await asyncio.sleep(slot - now)
        return slot


@dataclass
class _Window:
    commits: int = 0
    errors: int = 0
    indeterminate: int = 0
    drops: int = 0             # established connections lost without the client closing them
    reconnects: int = 0        # connections re-established after one was lost
    connect_failures: int = 0  # connection attempts the target refused or did not answer
    latencies_ms: list[float] | None = None
    journal_ms: list[float] | None = None

    def __post_init__(self) -> None:
        self.latencies_ms = []
        self.journal_ms = []


# workload.contended_share: the two groups whose results are also kept apart
CONTENDED_GROUP = "table_users"   # transactions that read and update a row of the contended table
OTHER_GROUP = "others"            # transactions that touch nothing but the marker table


@dataclass
class _GroupWindow:
    commits: int = 0
    errors: int = 0
    indeterminate: int = 0
    latencies_ms: list[float] | None = None

    def __post_init__(self) -> None:
        self.latencies_ms = []


@dataclass(frozen=True)
class MeasuredWindow:
    duration_s: float
    commits: int
    tps: float
    p99_ms: float | None          # database transaction latency, over every attempt
    journal_p99_ms: float | None  # driver-side marker flush latency (Arch §6.2)
    errors: int
    indeterminate: int
    drops: int = 0
    reconnects: int = 0
    connect_failures: int = 0
    p50_ms: float | None = None   # reported context; the SLO is defined on p99 (Framework §6.2)
    p95_ms: float | None = None
    # p99 corrected for stalls (coordinated omission); only the TPC-C engine reports it
    # (tpcc/samples.py corrected_latencies). None: not computed.
    p99_corrected_ms: float | None = None
    missed: int | None = None     # planned starts never made in the window (TPC-C engine); None: not counted


def percentile(values: list[float], q: float) -> float | None:
    """Nearest-rank percentile: the smallest value at or above fraction `q` of the sample."""
    if not values:
        return None
    ordered = sorted(values)
    rank = math.ceil(q * len(ordered))  # 1-based
    return ordered[max(0, rank - 1)]


def p99(values: list[float]) -> float | None:
    """Nearest-rank 99th percentile: the smallest value at or above 99% of the sample.

    `int(0.99 * n)` is one rank too high whenever 0.99n is integral -- at n = 100 it returns
    the maximum. An inflated baseline p99 widens the recovery SLO ceiling (1.5x baseline),
    which makes rto_to_slo_s optimistic, so the error is one-sided in the wrong direction."""
    if not values:
        return None
    ordered = sorted(values)
    rank = math.ceil(0.99 * len(ordered))  # 1-based
    return ordered[max(0, rank - 1)]


def group_of_workers(workload: Workload) -> list[str]:
    """The clerk group of every worker (docs/tpcc-contract.md §1): groups take workers in the
    order they are declared; without groups every worker is in contract.DEFAULT_GROUP."""
    if not workload.groups:
        return [contract.DEFAULT_GROUP] * workload.concurrency
    out: list[str] = []
    for g in workload.groups:
        out.extend([g.name] * g.clerks)
    return out


def _type_stats(w: _Window, elapsed: float) -> dict:
    lat = w.latencies_ms or []
    return {"commits": w.commits, "tps": w.commits / elapsed if elapsed > 0 else 0.0,
            "p50_ms": percentile(lat, 0.50), "p90_ms": percentile(lat, 0.90), "p99_ms": p99(lat),
            "max_ms": max(lat) if lat else None, "errors": w.errors,
            "business_rollbacks": 0}   # the custom workload has no expected rollbacks


def _group_stats(w: _Window, elapsed: float) -> dict:
    lat = w.latencies_ms or []
    return {"commits": w.commits, "tps": w.commits / elapsed if elapsed > 0 else 0.0,
            "p50_ms": percentile(lat, 0.50), "p95_ms": percentile(lat, 0.95), "p99_ms": p99(lat),
            "errors": w.errors, "indeterminate": w.indeterminate, "drops": w.drops}


class WorkloadDriver:
    def __init__(
        self,
        adapter: BaseDatabaseAdapter,
        workload: Workload,
        journals: MarkerJournals,
        stream: EventStream,
        history: HistoryWriter | None = None,
    ) -> None:
        if workload.profile not in ("oltp_write_heavy", "mixed") or not workload.transaction_markers:
            raise UnsupportedWorkload(
                f"workload profile {workload.profile!r} (markers={workload.transaction_markers}) is not built yet"
            )
        if not adapter.has(Capability.TRANSACTIONAL_MARKERS):
            raise UnsupportedWorkload(
                f"engine {adapter.engine!r} cannot record transaction markers, so RPO cannot be measured"
            )
        # `mixed` adds UPDATE/DELETE traffic beside the marker insert. Without it the workload
        # only ever appends, no row is ever superseded, and a bloat criterion cannot fail.
        self.churn = workload.profile == "mixed"
        if self.churn and not adapter.has(Capability.WORKLOAD_CHURN):
            raise UnsupportedWorkload(
                f"engine {adapter.engine!r} cannot run the churn workload, so cumulative bloat "
                "cannot be measured -- an insert-only load leaves no dead rows to find"
            )
        # `list_append`: the marker transaction also carries Elle's micro-operations, and the
        # history records what the database actually returned (Arch §10.3)
        self.list_append = workload.history == "list_append"
        if self.list_append and not adapter.has(Capability.LIST_APPEND_HISTORY):
            raise UnsupportedWorkload(
                f"engine {adapter.engine!r} cannot run list-append transactions, so no history "
                "can be checked")
        if self.list_append and self.churn:
            raise UnsupportedWorkload("list-append history and the churn workload are not combined")
        if self.list_append and history is None:
            raise UnsupportedWorkload("list-append workload needs a history writer")
        # the engine's own seeded key space, never a second copy of the number
        self.churn_keys = adapter.churn_key_space if self.churn else 0
        if self.churn and self.churn_keys < 1:
            raise UnsupportedWorkload(
                f"engine {adapter.engine!r} declares the churn capability but no key space"
            )
        # `contended_share`: that share of transactions also reads and updates one row of a
        # shared table (the table users), so a lock held on it has users to block; every
        # transaction's group is counted, and each second's figures are also emitted per group
        self.contended_share = workload.contended_share
        if self.contended_share is not None:
            if not adapter.has(Capability.CONTENDED_TABLE):
                raise UnsupportedWorkload(f"engine {adapter.engine!r} has no contended table")
            if self.churn or self.list_append:
                raise UnsupportedWorkload("the contended-table workload is not combined with churn or list-append")
        self.contended_keys = adapter.contended_key_space if self.contended_share is not None else 0
        if self.contended_share is not None and self.contended_keys < 1:
            raise UnsupportedWorkload(f"engine {adapter.engine!r} declares a contended table but no key space")
        self._contended_rng = random.Random(0x10C4)   # seeded: the same group sequence every run
        self._groups: dict[str, _GroupWindow] = (
            {CONTENDED_GROUP: _GroupWindow(), OTHER_GROUP: _GroupWindow()} if self.contended_share is not None else {})
        self.adapter = adapter
        self.workload = workload
        self.journals = journals
        self.history = history
        self.stream = stream
        self.limiter = RateLimiter(workload.rate_tps, keep_schedule=workload.latency_from == "intended_start")
        self._churn_rng = random.Random(0xC0FFEE)   # seeded: the same key sequence every run
        self._elle_rng = random.Random(0xE11E)
        # Elle: a process whose operation ended :info may still be running it, so it never
        # issues another -- the worker continues under a fresh process id (Jepsen convention)
        self._process: dict[int, int] = {}
        self._stop = asyncio.Event()
        self._window = _Window()
        self._tasks: list[asyncio.Task[None]] = []
        self._measure: _Window | None = None
        self._measure_t0 = 0.0
        self.failure: str | None = None
        self.connected_workers = 0   # workers that have opened their first session
        # docs/tpcc-contract.md: clerk groups (reported per group in every sample) and the
        # session settings each worker sets on its own connection (never ALTER ROLE)
        self._group_of = group_of_workers(workload)
        self._group_windows = {g: _Window() for g in dict.fromkeys(self._group_of)}
        self.session_settings = dict(workload.session)
        # the common workload (specs/007) turns these on; a scenario's own workload leaves them off
        self.histograms = False                  # latency histograms in every sample
        self.application_name: str | None = None  # the clerks' application_name

    async def wait_until_ready(self, poll_s: float = 0.1) -> None:
        """Return once every worker has opened its session -- the load the scenario declares
        is actually being offered. Bounded by the caller's phase timeout; a driver that has
        already failed returns at once so the abort monitor can report why."""
        while self.connected_workers < self.workload.concurrency and self.failure is None:
            await asyncio.sleep(poll_s)

    def begin_window(self) -> None:
        """Start an exact measurement window (baseline / steady-state check)."""
        self._measure = _Window()
        self._measure_t0 = time.monotonic()
        self.window_t0_ns = time.monotonic_ns()

    def end_window(self) -> MeasuredWindow:
        if self._measure is None:
            raise RuntimeError("end_window() without begin_window()")
        w, self._measure = self._measure, None
        duration = time.monotonic() - self._measure_t0
        return MeasuredWindow(
            duration_s=duration, commits=w.commits, tps=w.commits / duration if duration > 0 else 0.0,
            p99_ms=p99(w.latencies_ms or []), journal_p99_ms=p99(w.journal_ms or []),
            errors=w.errors, indeterminate=w.indeterminate, drops=w.drops,
            reconnects=w.reconnects, connect_failures=w.connect_failures,
            p50_ms=percentile(w.latencies_ms or [], 0.50), p95_ms=percentile(w.latencies_ms or [], 0.95),
        )

    async def start(self) -> None:
        self.stream.emit("workload", "start", profile=self.workload.profile,
                         concurrency=self.workload.concurrency, rate_tps=self.workload.rate_tps)
        if self.contended_share is not None:
            table = await self.adapter.prepare_contended_table()
            self.stream.emit("workload", "contended_table", contended_share=self.contended_share, **table)
        self._tasks = [asyncio.create_task(self._worker(i), name=f"worker-{i}") for i in range(self.workload.concurrency)]
        self._tasks.append(asyncio.create_task(self._sampler(), name="sampler"))

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self.stream.emit("workload", "stop")

    async def _sampler(self) -> None:
        """Samples carry the interval that was actually measured, not the nominal one.

        `asyncio.sleep(1.0)` yields at least 1 s, and more whenever the loop is busy -- which
        is exactly what happens during a recovery storm, the window these samples are used to
        judge. Dividing by the nominal 1 s would report a throughput the target never reached
        and could certify an SLO recovery that never happened (Arch §7.2)."""
        last = time.monotonic()
        while not self._stop.is_set():
            await asyncio.sleep(SAMPLE_INTERVAL_S)
            now = time.monotonic()
            elapsed, last = now - last, now
            w, self._window = self._window, _Window()
            groups, self._group_windows = self._group_windows, {g: _Window() for g in self._group_windows}
            self.stream.emit(
                "workload", "sample", interval_s=elapsed, commits=w.commits,
                tps=w.commits / elapsed if elapsed > 0 else 0.0,
                p99_ms=p99(w.latencies_ms or []), journal_p99_ms=p99(w.journal_ms or []),
                p50_ms=percentile(w.latencies_ms or [], 0.50), p90_ms=percentile(w.latencies_ms or [], 0.90),
                p95_ms=percentile(w.latencies_ms or [], 0.95), max_ms=max(w.latencies_ms) if w.latencies_ms else None,
                errors=w.errors, indeterminate=w.indeterminate, drops=w.drops,
                reconnects=w.reconnects, connect_failures=w.connect_failures,
                # extra fields (docs/tpcc-contract.md §2): one transaction type, and one entry
                # per clerk group; the fields above stay the totals the analysis reads
                **{contract.BY_TYPE: {contract.MARKER_TYPE: _type_stats(w, elapsed)},
                   contract.BY_GROUP: {g: _group_stats(gw, elapsed) for g, gw in groups.items()}},
                # the common workload only (specs/007): any window's percentiles from the samples
                # (no corrected_hist: this driver does not correct for stalls, as its windows say)
                **({"latency_hist": latency_histogram(w.latencies_ms or []),
                    "journal_hist": latency_histogram(w.journal_ms or [])} if self.histograms else {}),
            )
            # NL-N-I03 (workload.contended_share): the table users and the others, each second
            if self._groups:
                contended, self._groups = self._groups, {name: _GroupWindow() for name in self._groups}
                for name, g in contended.items():
                    lat = g.latencies_ms or []
                    self.stream.emit(
                        "workload", "group_sample", group=name, interval_s=elapsed, commits=g.commits,
                        tps=g.commits / elapsed if elapsed > 0 else 0.0, p99_ms=p99(lat),
                        max_ms=max(lat) if lat else None, errors=g.errors, indeterminate=g.indeterminate,
                    )

    def _fail(self, worker_id: int, exc: BaseException) -> None:
        """Record the first failure, emit it, and stop the load: the evidence is incomplete."""
        if self.failure is None:
            self.failure = f"worker {worker_id}: {type(exc).__name__}: {exc}"
            self.stream.emit("workload", "fatal", worker=worker_id, error=self.failure)
        self._stop.set()

    async def _worker(self, worker_id: int) -> None:
        try:
            await self._work(worker_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 -- recorded as fatal; the orchestrator aborts
            self._fail(worker_id, exc)

    async def _work(self, worker_id: int) -> None:
        session: DatabaseSession | None = None
        ever_connected = False
        try:
            while not self._stop.is_set():
                if session is not None and session.is_closed:
                    # the server (or the network) closed a connection we were not using
                    self._count(drops=1, worker_id=worker_id)
                    session = None
                if session is None:
                    try:
                        settings = dict(self.session_settings)
                        if self.application_name:
                            settings["application_name"] = self.application_name
                        if settings:
                            session = await self.adapter.session(timeout_s=CONNECT_TIMEOUT_S, settings=settings)
                        else:
                            session = await self.adapter.session(timeout_s=CONNECT_TIMEOUT_S)
                    except Exception:  # noqa: BLE001 -- engine-specific; the adapter owns the taxonomy
                        session = None
                        self._count(connect_failures=1, worker_id=worker_id)
                        await asyncio.sleep(RECONNECT_PAUSE_S)
                        continue
                    if ever_connected:
                        self._count(reconnects=1, worker_id=worker_id)
                    else:
                        self.connected_workers += 1
                    ever_connected = True
                session = await self._one_transaction(session, worker_id)
        finally:
            await _discard(session)

    async def _one_transaction(self, session: DatabaseSession, worker_id: int = 0) -> DatabaseSession | None:
        """One marker transaction. Returns the session to reuse, or None if it was lost."""
        intended = await self.limiter.acquire()
        seq, marker_id = self.journals.next_marker()
        # 1. journal + fdatasync BEFORE the commit is sent. Timed separately: if the driver
        # host's flush path is the bottleneck, the evidence must say so rather than leave a
        # low throughput unexplained.
        tj = time.monotonic()
        await self.journals.written(seq, marker_id, time.time())
        sent = time.monotonic()
        journal_ms = (sent - tj) * 1000
        # latency is timed from here: the send, or the intended start (workload.latency_from)
        t0 = intended if self.workload.latency_from == "intended_start" else sent

        if self.list_append:
            return await self._list_append_transaction(session, worker_id, seq, marker_id, t0, journal_ms)

        group = self._next_group()
        try:
            async with asyncio.timeout(TXN_TIMEOUT_S):
                if self.churn:
                    key = self._churn_rng.randrange(1, self.churn_keys + 1)
                    # one in CHURN_REPLACE_EVERY replaces the row instead of updating it,
                    # so line pointers churn as well as tuples
                    replace = self._churn_rng.randrange(CHURN_REPLACE_EVERY) == 0
                    outcome = await session.commit_marker_with_churn(seq, marker_id, key, replace)
                elif group == CONTENDED_GROUP:
                    key = self._contended_rng.randrange(1, self.contended_keys + 1)
                    outcome = await session.commit_marker_with_contended_row(seq, marker_id, key)
                else:
                    outcome = await session.commit_marker(seq, marker_id)
        except TimeoutError:
            outcome = TransactionOutcome.UNKNOWN
        except Exception:  # noqa: BLE001 -- anything the adapter did not classify is unknown
            outcome = TransactionOutcome.UNKNOWN
        return await self._settle(session, outcome, marker_id, t0, journal_ms, worker_id, group=group)

    def _next_group(self) -> str | None:
        """The group of the next transaction (workload.contended_share), or None without one."""
        if self.contended_share is None:
            return None
        return CONTENDED_GROUP if self._contended_rng.random() < self.contended_share else OTHER_GROUP

    async def _settle(self, session: DatabaseSession, outcome: TransactionOutcome, marker_id: str,
                      t0: float, journal_ms: float, worker_id: int | None = None,
                      group: str | None = None) -> DatabaseSession | None:
        """Count the outcome and journal the acknowledgement. Returns the session to reuse."""
        # Latency is recorded for EVERY attempt, not only the ones that committed: a client
        # waited for the failures too. Percentiles over survivors alone would read a stall that
        # ended in a timeout as no latency at all -- and a lower baseline p99 than the client saw.
        latency_ms = (time.monotonic() - t0) * 1000
        if group is not None:
            self._count_group(group, outcome, latency_ms)
        if outcome is TransactionOutcome.DEFINITELY_ABORTED:
            self._count(errors=1, latency_ms=latency_ms, worker_id=worker_id)
            return session
        if outcome is TransactionOutcome.UNKNOWN:
            # stays in written - acked (indeterminate); the connection was lost or is no
            # longer trustworthy, so it is discarded -- a dropped connection for the client
            self._count(indeterminate=1, drops=1, latency_ms=latency_ms, worker_id=worker_id)
            await _discard(session)
            return None
        # 3. only on acknowledgement
        t2 = time.monotonic()
        await self.journals.acknowledged(marker_id, time.time())
        journal_ms += (time.monotonic() - t2) * 1000
        self._count(commits=1, latency_ms=latency_ms, journal_ms=journal_ms, worker_id=worker_id)
        return session

    async def _list_append_transaction(self, session: DatabaseSession, worker_id: int, seq: int,
                                       marker_id: str, t0: float, journal_ms: float) -> DatabaseSession | None:
        """The marker transaction plus Elle's micro-operations. The :invoke is recorded before
        anything is sent; the completion records exactly what the database returned."""
        assert self.history is not None
        base = (seq // ELLE_TXNS_PER_WINDOW) * ELLE_KEYS
        read_key = base + self._elle_rng.randrange(ELLE_KEYS)
        append_key = base + self._elle_rng.randrange(ELLE_KEYS)
        invoked = [("r", read_key, None), ("append", append_key, seq), ("r", append_key, None)]
        process = self._process.setdefault(worker_id, worker_id)
        self.history.record("invoke", process, invoked)
        try:
            try:
                async with asyncio.timeout(TXN_TIMEOUT_S):
                    outcome, executed = await session.commit_marker_list_append(seq, marker_id, read_key, append_key)
            except TimeoutError:
                outcome, executed = TransactionOutcome.UNKNOWN, []
            except Exception:  # noqa: BLE001 -- anything the adapter did not classify is unknown
                outcome, executed = TransactionOutcome.UNKNOWN, []
        except asyncio.CancelledError:
            # the load is stopping mid-transaction: its outcome is unknown, and the history
            # must say so rather than end on a dangling invoke
            self._crash_process(worker_id, process, invoked, "interrupted")
            raise
        if outcome is TransactionOutcome.COMMITTED:
            self.history.record("ok", process, executed)
        elif outcome is TransactionOutcome.DEFINITELY_ABORTED:
            self.history.record("fail", process, invoked, error="aborted")
        else:
            self._crash_process(worker_id, process, invoked, "indeterminate")
        return await self._settle(session, outcome, marker_id, t0, journal_ms, worker_id)

    def _crash_process(self, worker_id: int, process: int, invoked: list, error: str) -> None:
        assert self.history is not None
        self.history.record("info", process, invoked, error=error)
        self._process[worker_id] = process + self.workload.concurrency

    def _count_group(self, group: str, outcome: TransactionOutcome, latency_ms: float) -> None:
        g = self._groups[group]
        if outcome is TransactionOutcome.COMMITTED:
            g.commits += 1
        elif outcome is TransactionOutcome.DEFINITELY_ABORTED:
            g.errors += 1
        else:
            g.indeterminate += 1
        assert g.latencies_ms is not None
        g.latencies_ms.append(latency_ms)

    def _count(self, *, commits: int = 0, errors: int = 0, indeterminate: int = 0, drops: int = 0,
               reconnects: int = 0, connect_failures: int = 0,
               latency_ms: float | None = None, journal_ms: float | None = None,
               worker_id: int | None = None) -> None:
        group = (self._group_windows.get(self._group_of[worker_id])
                 if worker_id is not None and 0 <= worker_id < len(self._group_of) else None)
        for w in (self._window, self._measure, group):
            if w is None:
                continue
            w.commits += commits
            w.errors += errors
            w.indeterminate += indeterminate
            w.drops += drops
            w.reconnects += reconnects
            w.connect_failures += connect_failures
            assert w.latencies_ms is not None and w.journal_ms is not None
            if latency_ms is not None:
                w.latencies_ms.append(latency_ms)
            if journal_ms is not None:
                w.journal_ms.append(journal_ms)


async def _discard(session: DatabaseSession | None) -> None:
    if session is None:
        return
    try:
        await session.close()
    except Exception:  # noqa: BLE001 -- best effort on a session already known to be broken
        pass
