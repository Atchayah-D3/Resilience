"""The 2c connection storm (NL-N-I02c) in its own process.

The storm's logins used to run on the harness's main event loop, next to the server-log reader, the
samplers and the new-connection probe. On 9 December 2026 that loop's thread was at 27% / 53% / 90%
of a core at the three levels (top -H on the harness host), so the 100% level fell short of its rate
on the harness's account, and the probe's login times grew with the storm because the probe waited
for the same loop -- neither said anything about the database.

So the storm runs here, in a process of its own (multiprocessing, spawn), with its own core and
event loop: the main harness only tells it each level's rate and collects its counts at the end. It
records its own load once a second -- its process CPU (100% = one core, the most an event loop can
use) and how late its event loop ran a 0.1 s timer -- per level, so the run can tell when the storm
process itself was the limit (control/faults/connection_leak.py makes such a run invalid).

The schedule is unchanged: one attempt due every 1/rate s goes into a waiting line, and the cap's
workers take them in order. One that comes due while every worker is busy waits for the next free
worker, at most STORM_MAX_LATE_S behind its schedule, and is dropped (counted) after that or when its
level ends. So the storm never backs off when the database slows, and loses nothing to its own
timing.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import multiprocessing
import os
import time
from collections.abc import Awaitable, Callable
from multiprocessing.connection import Connection
from typing import Any

import asyncpg

LEAK_APPLICATION_NAME = "resilience-leak"
TOO_MANY_CONNECTIONS = "53300"
ROLE_LIMIT_TEXT = "too many connections for role"
SERVER_FULL_TEXT = "too many clients already"
RESERVED_TEXT = "connection slots are reserved"

CONNECT_TIMEOUT_S = 10.0         # an attempt answered later than this counts as an error (hang)
CLOSE_TIMEOUT_S = 10.0
KEEP_STORM_RECORDS = 200         # first storm attempts kept in full, plus every unexpected one
STORM_TICK_S = 0.05
STORM_MAX_LATE_S = 1.0           # a scheduled storm attempt still waiting for a worker this long is dropped
LOAD_INTERVAL_S = 1.0            # the storm process records its own load this often
LAG_TICK_S = 0.1                 # the timer whose lateness shows how busy its event loop is
START_TIMEOUT_S = 60.0           # the process must report ready within this (imports included)
REPLY_TIMEOUT_S = 15.0
JOIN_TIMEOUT_S = 10.0


def refusal_kind(sqlstate: str | None, message: str | None) -> str:
    """What refused a login: `role_limit` (the role's CONNECTION LIMIT), `server_full` (every slot of
    the server taken), `reserved` (only superuser slots left), or `other`."""
    text = (message or "").lower()
    if sqlstate == TOO_MANY_CONNECTIONS:
        if ROLE_LIMIT_TEXT in text:
            return "role_limit"
        if SERVER_FULL_TEXT in text:
            return "server_full"
        if RESERVED_TEXT in text:
            return "reserved"
    return "other"


async def classify_login(connect: Callable[[], Awaitable[Any]]) -> tuple[dict[str, Any], Any]:
    """One login through `connect`: opened (the connection returned), refused (with what refused it)
    or an error (no answer in time, or the network)."""
    rec: dict[str, Any] = {"t_mono_ns": time.monotonic_ns()}
    t = time.monotonic()
    conn = None
    try:
        conn = await connect()
        rec["outcome"] = "opened"
    except asyncpg.PostgresError as exc:
        rec.update(outcome="refused", sqlstate=exc.sqlstate, error=str(exc)[:200],
                   kind=refusal_kind(exc.sqlstate, str(exc)))
    except Exception as exc:  # noqa: BLE001 -- recorded
        rec.update(outcome="error", sqlstate=None, error=f"{type(exc).__name__}: {exc}"[:200], kind="other")
    rec["seconds"] = round(time.monotonic() - t, 4)
    return rec, conn


async def storm_login(host: str, port: int, dbname: str, user: str) -> dict[str, Any]:
    """The storm's attempt, made in the storm process: one login as the leak login (password from
    ~/.pgpass, as every harness login); past a full limit nothing may open, so an opened connection is
    recorded and closed at once."""
    rec, conn = await classify_login(lambda: asyncpg.connect(
        host=host, port=port, database=dbname, user=user, timeout=CONNECT_TIMEOUT_S, command_timeout=None,
        server_settings={"application_name": LEAK_APPLICATION_NAME}))
    if conn is not None:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(conn.close(), CLOSE_TIMEOUT_S)
    return rec


def drop_waiting(storm: dict[str, Any]) -> None:
    """Every storm attempt still waiting for a worker is dropped, counted against its own level."""
    waiting = storm.get("waiting")
    while waiting:
        _, level = waiting.popleft()
        level["skipped"] += 1


class ProcessLoad:
    """This process's CPU between two readings, in % of one core (all its threads; an event loop
    can use at most one core)."""

    def __init__(self) -> None:
        self._last = (time.process_time(), time.monotonic())

    def __call__(self) -> float:
        cpu, wall = time.process_time(), time.monotonic()
        d_cpu, d_wall = cpu - self._last[0], wall - self._last[1]
        self._last = (cpu, wall)
        return 100.0 * d_cpu / d_wall if d_wall > 0 else 0.0


class StormRunner:
    """The storm's schedule, workers and counters, in whatever process runs it. `attempt` makes one
    login and returns its record (an opened connection already closed)."""

    def __init__(self, attempt: Callable[[], Awaitable[dict[str, Any]]], cap: int,
                 keep: int = KEEP_STORM_RECORDS) -> None:
        self._attempt = attempt
        self.keep = keep
        self.storm: dict[str, Any] = {"rate": 0.0, "level": None, "cap": max(1, cap), "levels": [], "kept": 0,
                                      "waiting": collections.deque(), "wake": asyncio.Event()}
        self.attempts: list[dict[str, Any]] = []
        self.load: list[dict[str, Any]] = []
        self.stop_event = asyncio.Event()
        self._lag_max = 0.0

    # --- the run's controls ---------------------------------------------------------------------

    def set_rate(self, rate_per_s: float, level: int) -> None:
        storm = self.storm
        now = time.monotonic_ns()
        if storm["levels"] and storm["levels"][-1].get("ended_mono_ns") is None:
            storm["levels"][-1]["ended_mono_ns"] = now
        drop_waiting(storm)                # what still waits belongs to the level that just ended
        storm["rate"], storm["level"] = float(rate_per_s), level
        if rate_per_s > 0:
            storm["levels"].append({"level": level, "rate_target": round(float(rate_per_s), 3), "started_mono_ns": now,
                                    "ended_mono_ns": None, "due": 0, "skipped": 0, "started": 0, "attempts": 0,
                                    "refused": {}, "opened": 0, "errors": 0, "max_s": 0.0, "late_max_s": 0.0,
                                    "late_sum_s": 0.0, "load_samples": 0, "proc_cpu_pct_sum": 0.0,
                                    "proc_cpu_pct_max": 0.0, "loop_lag_max_s": 0.0})

    def end(self) -> None:
        """No more attempts: the open level ends now, what waits is dropped."""
        storm = self.storm
        if storm["levels"] and storm["levels"][-1].get("ended_mono_ns") is None:
            storm["levels"][-1]["ended_mono_ns"] = time.monotonic_ns()
        storm["rate"] = 0.0
        drop_waiting(storm)
        self.stop_event.set()

    def state(self) -> dict[str, Any]:
        levels = []
        for lv in self.storm["levels"]:
            out = {k: v for k, v in lv.items() if k != "proc_cpu_pct_sum"}
            n = int(lv.get("load_samples") or 0)
            out["proc_cpu_pct_mean"] = round(lv["proc_cpu_pct_sum"] / n, 1) if n else None
            out["proc_cpu_pct_max"] = round(lv["proc_cpu_pct_max"], 1) if n else None
            out["loop_lag_max_s"] = round(lv["loop_lag_max_s"], 4) if n else None
            levels.append(out)
        return {"cap": self.storm["cap"], "levels": levels, "attempts": list(self.attempts), "load": list(self.load),
                "pid": os.getpid()}

    # --- the work -------------------------------------------------------------------------------

    async def run(self) -> None:
        """The schedule, the cap's workers and the load recorder, until end()."""
        workers = [asyncio.create_task(self._worker(), name=f"leak-storm-{i}") for i in range(self.storm["cap"])]
        recorders = [asyncio.create_task(self._lag_timer(), name="leak-storm-lag"),
                     asyncio.create_task(self._load_recorder(), name="leak-storm-load")]
        try:
            await self._schedule()
        finally:
            for t in (*workers, *recorders):
                t.cancel()
            await asyncio.gather(*workers, *recorders, return_exceptions=True)
            drop_waiting(self.storm)

    async def _schedule(self) -> None:
        """One attempt due every 1/rate s, put in the waiting line for the workers."""
        storm, stop = self.storm, self.stop_event
        due = time.monotonic()
        while not stop.is_set():
            rate = storm["rate"]
            now = time.monotonic()
            if rate <= 0 or not storm["levels"]:
                due = now
                await asyncio.sleep(STORM_TICK_S)
                continue
            if now < due:
                await asyncio.sleep(min(due - now, STORM_TICK_S))
                continue
            level = storm["levels"][-1]
            level["due"] += 1
            storm["waiting"].append((due, level))
            due = max(due + 1.0 / rate, now - 1.0)          # never a burst after a stall
            storm["wake"].set()

    async def _worker(self) -> None:
        """One of the cap's workers: the oldest attempt still due, at once; nothing waiting: sleep
        until the schedule adds one."""
        storm = self.storm
        while True:
            if not storm["waiting"]:
                storm["wake"].clear()
                await storm["wake"].wait()
                continue
            due, level = storm["waiting"].popleft()
            late = time.monotonic() - due
            if late > STORM_MAX_LATE_S or level is not (storm["levels"] or [None])[-1] or storm["rate"] <= 0:
                level["skipped"] += 1               # too far behind its schedule, or its level is over
                continue
            level["started"] += 1
            level["late_max_s"] = max(level["late_max_s"], round(max(0.0, late), 4))
            level["late_sum_s"] += max(0.0, late)
            await self._one(level)

    async def _one(self, level: dict[str, Any]) -> None:
        rec = await self._attempt()
        level["attempts"] += 1
        level["max_s"] = max(level["max_s"], rec["seconds"])
        if rec["outcome"] == "refused":
            level["refused"][rec["kind"]] = level["refused"].get(rec["kind"], 0) + 1
        elif rec["outcome"] == "opened":
            level["opened"] += 1
        else:
            level["errors"] += 1
        unexpected = not (rec["outcome"] == "refused" and rec.get("kind") == "role_limit")
        if self.storm["kept"] < self.keep or unexpected:
            self.storm["kept"] += 1
            self.attempts.append({**rec, "level": level["level"]})

    async def _lag_timer(self) -> None:
        """A 0.1 s timer: how late the event loop runs it is how busy the loop is."""
        while True:
            t = time.monotonic()
            await asyncio.sleep(LAG_TICK_S)
            self._lag_max = max(self._lag_max, time.monotonic() - t - LAG_TICK_S)

    async def _load_recorder(self) -> None:
        """Once a second: this process's CPU and its loop's worst lateness, kept and added to the
        level running at that moment."""
        cpu = ProcessLoad()
        while True:
            await asyncio.sleep(LOAD_INTERVAL_S)
            sample = {"t_mono_ns": time.monotonic_ns(), "cpu_pct": round(cpu(), 1),
                      "loop_lag_max_s": round(max(0.0, self._lag_max), 4)}
            self._lag_max = 0.0
            self.load.append(sample)
            levels = self.storm["levels"]
            if levels and levels[-1].get("ended_mono_ns") is None and self.storm["rate"] > 0:
                lv = levels[-1]
                lv["load_samples"] += 1
                lv["proc_cpu_pct_sum"] += sample["cpu_pct"]
                lv["proc_cpu_pct_max"] = max(lv["proc_cpu_pct_max"], sample["cpu_pct"])
                lv["loop_lag_max_s"] = max(lv["loop_lag_max_s"], sample["loop_lag_max_s"])


# --- the storm process ----------------------------------------------------------------------------

def storm_process_main(pipe: Connection, attempt: Callable[..., Awaitable[dict[str, Any]]],
                       attempt_args: tuple[Any, ...], cap: int, keep: int) -> None:
    """Entry of the storm process: serve the run's commands until `stop` (or the run's end of the
    pipe closes: the run is gone, so the storm stops)."""
    asyncio.run(_serve(pipe, attempt, attempt_args, cap, keep))


async def _serve(pipe: Connection, attempt: Callable[..., Awaitable[dict[str, Any]]],
                 attempt_args: tuple[Any, ...], cap: int, keep: int) -> None:
    runner = StormRunner(lambda: attempt(*attempt_args), cap, keep)
    loop = asyncio.get_running_loop()
    inbox: asyncio.Queue[tuple[Any, ...]] = asyncio.Queue()

    def readable() -> None:
        try:
            inbox.put_nowait(pipe.recv())
        except (EOFError, OSError):
            loop.remove_reader(pipe.fileno())
            inbox.put_nowait(("gone",))

    def reply(msg: tuple[Any, ...]) -> None:
        with contextlib.suppress(Exception):
            pipe.send(msg)

    loop.add_reader(pipe.fileno(), readable)
    task = asyncio.create_task(runner.run(), name="leak-storm")
    reply(("ready", os.getpid()))
    try:
        while True:
            cmd = await inbox.get()
            if cmd[0] == "rate":
                runner.set_rate(float(cmd[1]), int(cmd[2]))
                reply(("ok", None))
            elif cmd[0] == "state":
                reply(("ok", runner.state()))
            elif cmd[0] in ("stop", "gone"):
                runner.end()
                await task
                if cmd[0] == "stop":
                    reply(("ok", runner.state()))
                return
            else:
                reply(("error", f"unknown command {cmd[0]!r}"))
    finally:
        runner.end()
        if not task.done():
            task.cancel()
            with contextlib.suppress(BaseException):
                await task
        with contextlib.suppress(Exception):
            loop.remove_reader(pipe.fileno())


class StormProcess:
    """The run's handle on the storm process."""

    def __init__(self, attempt: Callable[..., Awaitable[dict[str, Any]]], attempt_args: tuple[Any, ...],
                 cap: int, keep: int = KEEP_STORM_RECORDS) -> None:
        self._args = (attempt, attempt_args, max(1, cap), keep)
        self._pipe: Connection | None = None
        self._proc: multiprocessing.process.BaseProcess | None = None
        self._lock = asyncio.Lock()
        self.pid: int | None = None
        self.final: dict[str, Any] | None = None
        self.stopped = False

    async def start(self, timeout_s: float = START_TIMEOUT_S) -> int:
        ctx = multiprocessing.get_context("spawn")     # never fork a process with an event loop and threads
        parent, child = ctx.Pipe(duplex=True)
        proc = ctx.Process(target=storm_process_main, args=(child, *self._args), name="resilience-leak-storm",
                           daemon=True)
        proc.start()
        child.close()
        self._pipe, self._proc = parent, proc
        try:
            msg = await self._recv(timeout_s)
        except Exception:
            await self._kill()
            raise
        if msg[0] != "ready":
            await self._kill()
            raise RuntimeError(f"the storm process did not start: {msg!r}"[:300])
        self.pid = int(msg[1])
        return self.pid

    async def _recv(self, timeout_s: float) -> tuple[Any, ...]:
        pipe = self._pipe
        assert pipe is not None

        def get() -> tuple[Any, ...]:
            if not pipe.poll(timeout_s):
                raise TimeoutError(f"the storm process did not answer within {timeout_s:g} s")
            return pipe.recv()
        return await asyncio.to_thread(get)

    async def request(self, *cmd: Any, timeout_s: float = REPLY_TIMEOUT_S) -> Any:
        if self._pipe is None or self.stopped:
            raise RuntimeError("the storm process is not running")
        async with self._lock:
            self._pipe.send(cmd)
            msg = await self._recv(timeout_s)
        if msg[0] != "ok":
            raise RuntimeError(f"the storm process refused {cmd[0]!r}: {msg[1] if len(msg) > 1 else msg}")
        return msg[1]

    async def set_rate(self, rate_per_s: float, level: int) -> None:
        await self.request("rate", rate_per_s, level)

    async def state(self) -> dict[str, Any]:
        if self.stopped:
            return self.final or {}
        return await self.request("state")

    async def stop(self) -> dict[str, Any] | None:
        """Ends the storm and the process; its final counters, or None when it could not report them
        (it is then killed, and the run's counters say so)."""
        if self.stopped:
            return self.final
        state = None
        if self._pipe is not None and self._proc is not None and self._proc.is_alive():
            with contextlib.suppress(Exception):
                state = await self.request("stop", timeout_s=REPLY_TIMEOUT_S + CLOSE_TIMEOUT_S)
        self.stopped = True
        await self._kill()
        self.final = state
        return state

    async def _kill(self) -> None:
        proc, pipe = self._proc, self._pipe
        if proc is not None:
            await asyncio.to_thread(proc.join, JOIN_TIMEOUT_S)
            if proc.is_alive():
                proc.kill()
                await asyncio.to_thread(proc.join, JOIN_TIMEOUT_S)
        if pipe is not None:
            with contextlib.suppress(Exception):
                pipe.close()
