"""The bulk load's loader (NL-N-I05a, spec 013) in a process of its own.

One connection as the loader login, tagged application_name = 'resilience-loader', and ONE
`COPY <table> (<columns>) FROM STDIN (FORMAT csv)` fed from the data file: read in BLOCK_BYTES blocks
cut at a line end, the file again and again. One statement is one transaction: every row is committed
when the COPY ends, none before. The control run (batch_rows) sends the same rows as one COPY after
another of `batch_rows` rows each, each committed when it ends. The reload mode (5b) repeats rounds of
`TRUNCATE` + one COPY of one pass of the file, each round one transaction. Rows are counted as they are sent (the newlines in each block), so
the run knows exactly what it sent; the server's own count comes back in the COPY's command tag.

It runs here, apart from the harness's main event loop (log reader, samplers, probes), for the same
reason as 2c's storm (leak_storm.py): neither may slow the other. It records its own CPU (100% = one
core) and how late its event loop ran a 0.1 s timer, once a second.

Commands over the pipe: `begin` (start the COPY; answered once rows flow), `state`, `finish` (stop at
the next line end, end the COPY and wait for its commit), `abort` (fail the COPY: the server rolls it
back), `stop`. The COPY also ends by itself at the row cap or after `passes_max` passes of the file.
If the run's end of the pipe closes (the run is gone), an unfinished COPY is aborted.
"""

from __future__ import annotations

import asyncio
import contextlib
import multiprocessing
import os
import time
from collections.abc import AsyncIterator, Iterator
from multiprocessing.connection import Connection
from typing import Any

import asyncpg

from resilience_tests.adapters.postgresql.leak_storm import ProcessLoad

LOADER_APPLICATION_NAME = "resilience-loader"
BLOCK_BYTES = 1 << 20
CONNECT_TIMEOUT_S = 30.0
LOAD_INTERVAL_S = 1.0
LAG_TICK_S = 0.1
START_TIMEOUT_S = 60.0
BEGIN_TIMEOUT_S = 60.0
REPLY_TIMEOUT_S = 15.0
JOIN_TIMEOUT_S = 10.0
CLOSE_TIMEOUT_S = 10.0
DONE_PHASES = ("committed", "failed", "aborted")


class LoadAborted(Exception):
    """Raised inside the COPY's data stream: asyncpg then fails the COPY (CopyFail) and the server
    rolls it back."""


def cut_rows(block: bytes, rows: int) -> bytes:
    """The first `rows` lines of `block` (with their newlines)."""
    end = -1
    for _ in range(rows):
        end = block.index(b"\n", end + 1)
    return block[:end + 1]


def file_blocks(path: str, block_bytes: int = BLOCK_BYTES) -> Iterator[bytes]:
    """One pass of the file, in blocks that end at a line end."""
    with open(path, "rb") as fh:
        while True:
            block = fh.read(block_bytes)
            if not block:
                return
            if not block.endswith(b"\n"):
                block += fh.readline()
            yield block


class Feed:
    """The COPYs' data: the file again and again, counted, until told to finish or a cap is reached.

    Without `batch_rows` (5a) one COPY takes all of it. With `batch_rows` (the control run) each COPY's
    `blocks()` ends after that many rows, and the next COPY's continues from the same place in the file
    (a block cut at a batch's end keeps its other part for the next one), so the rows sent are exactly
    those of one COPY, only committed in pieces."""

    def __init__(self, path: str, file_rows: int, row_cap: int, passes_max: int | None,
                 block_bytes: int = BLOCK_BYTES, batch_rows: int | None = None) -> None:
        self.path, self.file_rows, self.row_cap, self.passes_max = path, file_rows, row_cap, passes_max
        self.block_bytes, self.batch_rows = block_bytes, batch_rows
        self.rows_sent = self.bytes_sent = self.passes = 0
        self.finish_reason: str | None = None
        self.abort_reason: str | None = None
        self.ended_by: str | None = None
        self.done = False                       # the whole load is over (cap, passes, finish)
        self.first_block_mono_ns: int | None = None
        self.flowing = asyncio.Event()
        self._source = self._passes()
        self._pending: bytes | None = None

    def _passes(self) -> Iterator[bytes]:
        while True:
            if self.passes_max is not None and self.passes >= self.passes_max:
                self.ended_by = self.ended_by or "passes"
                return
            self.passes += 1
            yield from file_blocks(self.path, self.block_bytes)

    def _next_block(self) -> bytes | None:
        if self._pending is not None:
            block, self._pending = self._pending, None
            return block
        return next(self._source, None)

    async def round_blocks(self, rec: dict[str, Any]) -> AsyncIterator[bytes]:
        """One reload round's COPY data (5b): one whole pass of the file, counted into the round's record.
        A finish does not cut it short (finishing means no new round); only an abort does."""
        self.passes += 1
        for block in file_blocks(self.path, self.block_bytes):
            if self.abort_reason:
                raise LoadAborted(self.abort_reason)
            rows = block.count(b"\n")
            self.rows_sent += rows
            self.bytes_sent += len(block)
            rec["rows_sent"] += rows
            if self.first_block_mono_ns is None:
                self.first_block_mono_ns = time.monotonic_ns()
                self.flowing.set()
            yield block
            await asyncio.sleep(0)

    async def blocks(self) -> AsyncIterator[bytes]:
        """One COPY's data: up to `batch_rows` rows (without batches: all of the load)."""
        in_batch = 0
        while True:
            if self.abort_reason:
                self.ended_by = "abort"
                raise LoadAborted(self.abort_reason)
            if self.finish_reason:
                self.ended_by, self.done = self.finish_reason, True
                return
            block = self._next_block()
            if block is None:
                self.done = True                # every pass sent (ended_by "passes")
                return
            rows = block.count(b"\n")
            left = self.row_cap - self.rows_sent
            if self.batch_rows is not None:
                left = min(left, self.batch_rows - in_batch)
            if rows > left:
                head = cut_rows(block, left)
                self._pending = block[len(head):]
                block, rows = head, left
            self.rows_sent += rows
            self.bytes_sent += len(block)
            in_batch += rows
            if self.first_block_mono_ns is None:
                self.first_block_mono_ns = time.monotonic_ns()
                self.flowing.set()
            yield block
            await asyncio.sleep(0)          # let the pipe and the recorder run between blocks
            if self.rows_sent >= self.row_cap:
                self.ended_by, self.done = "row_cap", True
                return
            if self.batch_rows is not None and in_batch >= self.batch_rows:
                return                          # this batch is complete; the load goes on


class Loader:
    """The COPY on one connection, and this process's own load."""

    def __init__(self, conn: Any, table: str, schema: str, columns: list[str], feed: Feed,
                 mode: str = "import") -> None:
        self.conn, self.table, self.schema, self.columns, self.feed = conn, table, schema, columns, feed
        self.mode = mode
        self.rounds: list[dict[str, Any]] = []
        self.phase = "connected"
        self.rows_copied: int | None = None
        self.commits = 0
        self.committed_mono_ns: int | None = None
        self.error: str | None = None
        self.load: list[dict[str, Any]] = []
        self._lag_max = 0.0
        self.task: asyncio.Task[None] | None = None

    def begin(self) -> None:
        self.phase = "streaming"
        work = self._reload() if self.mode == "reload" else self._copy()
        self.task = asyncio.create_task(work, name="bulk-load-copy")

    async def _reload(self) -> None:
        """5b: round after round, each one transaction -- TRUNCATE, COPY of one pass of the file, commit --
        until told to finish (no new round then) or aborted (the round in progress is rolled back: the
        table keeps the previous round). A round that fails ends the load."""
        feed, rec = self.feed, None
        self.rows_copied = 0
        try:
            while not feed.finish_reason and not feed.abort_reason:
                rec = {"round": len(self.rounds) + 1, "started_mono_ns": time.monotonic_ns(), "truncate_s": None,
                       "rows_sent": 0, "rows_copied": None, "committed_mono_ns": None, "outcome": "running"}
                self.rounds.append(rec)
                try:
                    async with self.conn.transaction():
                        started = time.monotonic()
                        await self.conn.execute(f"TRUNCATE {self.schema}.{self.table}")
                        rec["truncate_s"] = round(time.monotonic() - started, 4)
                        status = await self.conn.copy_to_table(self.table, schema_name=self.schema,
                                                               columns=self.columns, source=feed.round_blocks(rec),
                                                               format="csv", timeout=None)
                except LoadAborted as exc:
                    # rolled back: cancelled at the finish cap (a finish was asked) or aborted (a revert)
                    rec.update(outcome="cancelled" if feed.finish_reason else "aborted", error=str(exc)[:300])
                    break
                rows = int(str(status).split()[-1])
                rec.update(rows_copied=rows, committed_mono_ns=time.monotonic_ns(), outcome="committed")
                self.rows_copied += rows
                self.commits += 1
                self.committed_mono_ns = rec["committed_mono_ns"]
            aborted = bool(self.rounds) and self.rounds[-1]["outcome"] == "aborted"
            feed.ended_by = "abort" if aborted else (feed.finish_reason or feed.ended_by)
            feed.done = True
            self.phase = "aborted" if aborted or not self.commits else "committed"
            if aborted:
                self.error = self.rounds[-1].get("error")
        except Exception as exc:  # noqa: BLE001 -- the round failed and was rolled back; the load ends
            if rec is not None:
                rec.update(outcome="failed", error=f"{type(exc).__name__}: {exc}"[:300])
            self.phase, self.error = "failed", f"{type(exc).__name__}: {exc}"[:300]
            feed.ended_by, feed.done = feed.ended_by or "error", True
        finally:
            feed.flowing.set()

    async def _copy(self) -> None:
        """One COPY (5a), or one COPY per batch, each committed, until the feed is done (the control
        run). Each COPY is one statement and so one transaction: committed when it ends."""
        feed = self.feed
        self.rows_copied = 0
        try:
            while True:
                status = await self.conn.copy_to_table(self.table, schema_name=self.schema, columns=self.columns,
                                                       source=feed.blocks(), format="csv", timeout=None)
                self.rows_copied += int(str(status).split()[-1])
                self.commits += 1
                self.committed_mono_ns = time.monotonic_ns()
                if feed.done or feed.batch_rows is None:
                    break
                if feed.finish_reason:          # asked to finish right at a batch's end: no empty COPY
                    feed.ended_by, feed.done = feed.finish_reason, True
                    break
                if feed.abort_reason:
                    feed.ended_by = "abort"
                    raise LoadAborted(feed.abort_reason)
            self.phase = "committed"
        except LoadAborted as exc:
            self.phase, self.error = "aborted", str(exc)[:300]
        except Exception as exc:  # noqa: BLE001 -- recorded: the running COPY failed, nothing of it is committed
            self.phase, self.error = "failed", f"{type(exc).__name__}: {exc}"[:300]
            self.feed.ended_by = self.feed.ended_by or "error"
        finally:
            self.feed.flowing.set()             # never leave `begin` waiting on a COPY that ended

    def state(self) -> dict[str, Any]:
        f = self.feed
        cpu = [s["cpu_pct"] for s in self.load]
        return {"phase": self.phase, "rows_sent": f.rows_sent, "bytes_sent": f.bytes_sent, "passes": f.passes,
                "ended_by": f.ended_by, "rows_copied": self.rows_copied, "committed_mono_ns": self.committed_mono_ns,
                "commits": self.commits, "batch_rows": f.batch_rows, "mode": self.mode,
                "rounds": [dict(r) for r in self.rounds],
                "started_mono_ns": f.first_block_mono_ns, "error": self.error, "load": list(self.load),
                "cpu_pct_mean": round(sum(cpu) / len(cpu), 1) if cpu else None,
                "cpu_pct_max": max(cpu) if cpu else None,
                "loop_lag_max_s": max((s["loop_lag_max_s"] for s in self.load), default=None)}

    async def wait_done(self, timeout_s: float) -> None:
        if self.task is not None:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(self.task), timeout_s)

    async def lag_timer(self) -> None:
        while True:
            t = time.monotonic()
            await asyncio.sleep(LAG_TICK_S)
            self._lag_max = max(self._lag_max, time.monotonic() - t - LAG_TICK_S)

    async def recorder(self) -> None:
        cpu = ProcessLoad()
        while True:
            await asyncio.sleep(LOAD_INTERVAL_S)
            if self.phase in ("streaming", "finishing"):
                self.load.append({"t_mono_ns": time.monotonic_ns(), "cpu_pct": round(cpu(), 1),
                                  "loop_lag_max_s": round(max(0.0, self._lag_max), 4), "rows_sent": self.feed.rows_sent})
            else:
                cpu()
            self._lag_max = 0.0


# --- the loader process ------------------------------------------------------------------------

def loader_process_main(pipe: Connection, connect: dict[str, Any], copy: dict[str, Any]) -> None:
    asyncio.run(_serve(pipe, connect, copy))


async def _serve(pipe: Connection, connect: dict[str, Any], copy: dict[str, Any]) -> None:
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

    try:
        conn = await asyncpg.connect(**connect, timeout=CONNECT_TIMEOUT_S, command_timeout=None,
                                     server_settings={"application_name": LOADER_APPLICATION_NAME})
        backend_pid = int(await conn.fetchval("SELECT pg_backend_pid()"))
    except Exception as exc:  # noqa: BLE001 -- reported to the run, which then refuses the load
        reply(("error", f"the loader login could not connect: {type(exc).__name__}: {exc}"[:300]))
        return
    feed = Feed(copy["file_path"], int(copy["file_rows"]), int(copy["row_cap"]), copy.get("passes_max"),
                batch_rows=copy.get("batch_rows"))
    loader = Loader(conn, copy["table"], copy["schema"], list(copy["columns"]), feed, mode=copy.get("mode") or "import")
    loop.add_reader(pipe.fileno(), readable)
    helpers = [asyncio.create_task(loader.lag_timer()), asyncio.create_task(loader.recorder())]
    reply(("ready", os.getpid(), backend_pid))
    try:
        while True:
            cmd = await inbox.get()
            if cmd[0] == "begin":
                loader.begin()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(feed.flowing.wait(), BEGIN_TIMEOUT_S)
                reply(("ok", loader.state()))
            elif cmd[0] == "state":
                reply(("ok", loader.state()))
            elif cmd[0] == "finish":
                if loader.phase == "streaming":
                    loader.phase = "finishing"
                    feed.finish_reason = str(cmd[1])
                await loader.wait_done(float(cmd[2]))
                reply(("ok", loader.state()))
            elif cmd[0] in ("abort", "stop", "gone"):
                if loader.phase in ("streaming", "finishing"):
                    feed.abort_reason = str(cmd[1]) if len(cmd) > 1 else "the run ended"
                    await loader.wait_done(CLOSE_TIMEOUT_S)
                if cmd[0] != "gone":
                    reply(("ok", loader.state()))
                if cmd[0] != "abort":
                    return
            else:
                reply(("error", f"unknown command {cmd[0]!r}"))
    finally:
        for t in helpers:
            t.cancel()
        if loader.task is not None and not loader.task.done():
            loader.task.cancel()
        with contextlib.suppress(BaseException):
            await asyncio.gather(*helpers, *( [loader.task] if loader.task else []), return_exceptions=True)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(conn.close(), CLOSE_TIMEOUT_S)
        with contextlib.suppress(Exception):
            loop.remove_reader(pipe.fileno())


class LoaderProcess:
    """The run's handle on the loader process."""

    def __init__(self, connect: dict[str, Any], copy: dict[str, Any]) -> None:
        self._args = (connect, copy)
        self._pipe: Connection | None = None
        self._proc: multiprocessing.process.BaseProcess | None = None
        self._lock = asyncio.Lock()
        self.pid: int | None = None
        self.backend_pid: int | None = None
        self.final: dict[str, Any] | None = None
        self.stopped = False

    async def start(self, timeout_s: float = START_TIMEOUT_S) -> tuple[int, int]:
        ctx = multiprocessing.get_context("spawn")     # never fork a process with an event loop and threads
        parent, child = ctx.Pipe(duplex=True)
        proc = ctx.Process(target=loader_process_main, args=(child, *self._args), name="resilience-loader",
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
            raise RuntimeError(f"the loader process did not start: {msg[1] if len(msg) > 1 else msg!r}"[:300])
        self.pid, self.backend_pid = int(msg[1]), int(msg[2])
        return self.pid, self.backend_pid

    async def _recv(self, timeout_s: float) -> tuple[Any, ...]:
        pipe = self._pipe
        assert pipe is not None

        def get() -> tuple[Any, ...]:
            if not pipe.poll(timeout_s):
                raise TimeoutError(f"the loader process did not answer within {timeout_s:g} s")
            return pipe.recv()
        return await asyncio.to_thread(get)

    async def request(self, *cmd: Any, timeout_s: float = REPLY_TIMEOUT_S) -> Any:
        if self._pipe is None or self.stopped:
            raise RuntimeError("the loader process is not running")
        async with self._lock:
            self._pipe.send(cmd)
            msg = await self._recv(timeout_s)
        if msg[0] != "ok":
            raise RuntimeError(f"the loader process refused {cmd[0]!r}: {msg[1] if len(msg) > 1 else msg}")
        return msg[1]

    async def begin(self) -> dict[str, Any]:
        return await self.request("begin", timeout_s=BEGIN_TIMEOUT_S + REPLY_TIMEOUT_S)

    async def state(self) -> dict[str, Any]:
        if self.stopped:
            return self.final or {}
        return await self.request("state")

    async def finish(self, ended_by: str, timeout_s: float) -> dict[str, Any]:
        return await self.request("finish", ended_by, timeout_s, timeout_s=timeout_s + REPLY_TIMEOUT_S)

    async def stop(self, reason: str = "stopped by the harness") -> dict[str, Any] | None:
        """Ends the process (an unfinished COPY is aborted first); its final state, or None when it could
        not report it (it is then killed)."""
        if self.stopped:
            return self.final
        state = None
        if self._pipe is not None and self._proc is not None and self._proc.is_alive():
            with contextlib.suppress(Exception):
                state = await self.request("stop", reason, timeout_s=REPLY_TIMEOUT_S + CLOSE_TIMEOUT_S)
        self.stopped = True
        await self._kill()
        self.final = state if state is not None else self.final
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
