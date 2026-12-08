"""Per-process CPU and memory of the database's sessions, sampled while a scenario runs.

Run it in its own terminal on the harness host, next to a scenario run (start it before the
scenario, stop it with Ctrl-C after). Every second it asks the database which processes are
the harness's lock pile-up sessions, the workload's sessions and the background workers, then
reads their CPU time and memory from /proc on the target over SSH:

    long read            application_name resilience-lock-reader
    ALTER TABLE          application_name resilience-lock-ddl
    workload backends    application_name resilience-workload (all of them)
    checkpointer, WAL writer, background writer, autovacuum workers   (by backend type)

Each sample is one JSON line: CPU as cumulative clock ticks (utime + stime) and memory as VmRSS
(everything the process has in RAM, including the shared buffers it has touched), RssAnon (its
own private memory) and RssShmem (shared memory it has touched). Read only: it changes nothing on
the target, holds no lock, and its own session (application_name resilience-proc-sampler) is not
one the scenario's cleanup counts. A lost connection -- the scenario's init restarts the server
to apply its settings, the network drops -- is written as a gap and the sampler reconnects; it
never stops on its own. Evidence only, never part of a verdict.

    python -m resilience_tests.observability.proc_sampler --env e2-u22-3 [--out FILE] [--seconds N]

Then: python -m resilience_tests.reporting.resource_phases <run_dir> --proc FILE
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
from pathlib import Path

import asyncssh

from resilience_tests.adapters import postgresql  # noqa: F401  (registers the adapter)
from resilience_tests.adapters.base import adapter_for
from resilience_tests.control.profile import load_profile
from resilience_tests.execution.remote import RemoteHost

APPLICATION_NAME = "resilience-proc-sampler"
WATCHED_APPS = ("resilience-lock-reader", "resilience-lock-ddl", "resilience-workload")
WATCHED_TYPES = ("checkpointer", "walwriter", "background writer", "autovacuum worker")
STATUS_KEYS = ("VmRSS", "RssAnon", "RssShmem")
RECONNECT_PAUSE_S = 2.0
# what a restarted server or a dropped network raises (the adapter reports a lost database connection
# as ConnectionError); anything else is a bug and stops the sampler
LOST = (asyncssh.Error, OSError, TimeoutError, ConnectionError)


def proc_command(pids: list[int]) -> str:
    """One shell command that prints each pid's /proc stat line and memory lines."""
    return "cd /proc && for p in " + " ".join(str(p) for p in pids) + "; do " \
           "echo \"P $p\"; cat $p/stat 2>/dev/null; grep -E '^(VmRSS|RssAnon|RssShmem):' $p/status 2>/dev/null; done"


def parse_proc(text: str) -> dict[int, dict[str, int]]:
    """{pid: {ticks, VmRSS, RssAnon, RssShmem}} (kB for memory); a pid that ended is left out."""
    out: dict[int, dict[str, int]] = {}
    pid = None
    for line in text.splitlines():
        if line.startswith("P "):
            pid = int(line[2:])
            continue
        if pid is None:
            continue
        if ") " in line and line.startswith(f"{pid} ("):   # the stat line; the name may hold spaces
            fields = line.rsplit(") ", 1)[1].split()
            out.setdefault(pid, {})["ticks"] = int(fields[11]) + int(fields[12])   # utime + stime
            continue
        key, _, value = line.partition(":")
        if key in STATUS_KEYS and pid in out:
            out[pid][key] = int(value.split()[0])
    return {p: v for p, v in out.items() if "ticks" in v}


class SessionWatch:
    """The watched sessions, read through the database adapter (the only code that knows the engine);
    it keeps one connection named APPLICATION_NAME and reconnects after a loss."""

    def __init__(self, adapter) -> None:
        self.adapter = adapter

    async def fetch(self) -> list[dict]:
        return await self.adapter.watched_sessions(WATCHED_APPS, WATCHED_TYPES, APPLICATION_NAME)

    async def close(self) -> None:
        await self.adapter.close_watched_sessions()


async def connect_db(node, engine):
    return SessionWatch(adapter_for(engine, node))


async def connect_host(node):
    host = RemoteHost(node.ssh, connect_timeout_s=10)
    await host.connect()
    return host


async def _close(conn, host) -> None:
    for c in (conn, host):
        if c is not None:
            try:
                await c.close()
            except Exception:                      # already gone: nothing left to close
                pass


async def sample(env_name: str, out: Path, seconds: float | None, interval: float, node=None,
                 engine: str | None = None) -> None:
    if node is None:
        profile = load_profile(env_name)
        node, engine = profile.nodes[0], profile.database.engine
    stop_at = time.monotonic() + seconds if seconds else None
    running = lambda: stop_at is None or time.monotonic() < stop_at
    conn = host = None
    tick, n = None, 0
    with out.open("a") as f:
        def write(record: dict) -> None:
            f.write(json.dumps(record) + "\n")
            f.flush()

        print(f"sampling {node.name} every {interval:g} s into {out} (Ctrl-C to stop)", flush=True)
        try:
            while running():
                began = time.monotonic()
                try:
                    if conn is None or host is None:
                        conn, host = await connect_db(node, engine), await connect_host(node)
                        if tick is None:
                            tick = int((await host.run("getconf CLK_TCK", timeout_s=10)).stdout.strip() or 100)
                            write({"kind": "start", "t": time.time(), "node": node.name, "clk_tck": tick})
                    rows = await conn.fetch()
                    pids = [r["pid"] for r in rows]
                    procs = parse_proc((await host.run(proc_command(pids), timeout_s=10, check=False)).stdout) if pids else {}
                except LOST as exc:                # a restart or a network drop: note the gap, reconnect
                    write({"kind": "gap", "t": time.time(), "error": f"{type(exc).__name__}: {exc}"[:300]})
                    print(f"{time.strftime('%H:%M:%S')}  connection lost ({type(exc).__name__}); reconnecting", flush=True)
                    await _close(conn, host)
                    conn = host = None
                    await asyncio.sleep(RECONNECT_PAUSE_S)
                    continue
                write({"kind": "sample", "t": time.time(), "procs": {
                    str(r["pid"]): {"app": r["app"], "type": r["type"], "state": r["state"], "wait": r["wait"],
                                    **procs[r["pid"]]} for r in rows if r["pid"] in procs}})
                n += 1
                if n % 30 == 0:
                    print(f"{time.strftime('%H:%M:%S')}  {n} samples, {len(procs)} processes", flush=True)
                await asyncio.sleep(max(0.0, interval - (time.monotonic() - began)))
        finally:
            await _close(conn, host)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--env", required=True)
    ap.add_argument("--out", help="JSON-lines file (default ~/resilience-runs/proc-<time>.jsonl)")
    ap.add_argument("--seconds", type=float, help="stop after this long (default: until Ctrl-C)")
    ap.add_argument("--interval", type=float, default=1.0)
    a = ap.parse_args(argv)
    out = Path(a.out or f"~/resilience-runs/proc-{time.strftime('%Y%m%d-%H%M%S')}.jsonl").expanduser()
    try:
        asyncio.run(sample(a.env, out, a.seconds, a.interval))
    except KeyboardInterrupt:
        pass
    print(out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
