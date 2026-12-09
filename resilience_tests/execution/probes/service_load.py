"""The target machine's CPU, split into the database service's own share and everything else
(specs/011-calibrated-normal): who else loads the machine while a calibration or a baseline runs.

Every SAMPLE_INTERVAL_S, over one SSH session, without root:

  /proc/stat       the machine's busy and steal time (first line, jiffies since boot)
  /proc/meminfo    MemAvailable: what processes can still get (free memory plus the cache the
                   kernel can give back; vmstat's "free" leaves the cache out)
  cpu.stat         the database service's own CPU time (its cgroup v2 `usage_usec`; the cgroup is
                   named by `systemctl show -p ControlGroup --value <service>`)
  memory.current   the database service's own memory (its cgroup, page cache it uses included)
  memory.stat      that memory split: anon (the processes' private memory), shmem (shared memory:
                   PostgreSQL's shared_buffers) and file (page cache, shmem included -- the kernel
                   counts shared memory as cache, so file cache = file - shmem)

and emits service_load/sample {machine_busy_pct, steal_pct, service_pct, other_pct, cpus,
mem_available_kb, service_memory_kb, service_process_kb, service_shared_kb, service_file_cache_kb}:
busy and steal as % of the whole machine (all cores), the service's CPU in the same unit, other =
busy minus the service (the second database, the mail tool, the harness's own SSH sessions ...),
and the memory figures. service_memory_kb includes file cache the kernel gives back when needed, so
it can exceed MemAvailable; the split says how much of it the database really holds. Emits service_load/unavailable
{error} once per failure; a figure it cannot read is left out, never 0.

machine_fingerprint() reads, once: the CPU count, the memory, and the service's resource limits.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from typing import Any

import asyncssh

from resilience_tests.control.profile import Node
from resilience_tests.execution.remote import RemoteHost
from resilience_tests.observability.event_stream import EventStream

SAMPLE_INTERVAL_S = 5.0
RECONNECT_PAUSE_S = 5.0
SSH_TIMEOUT_S = 10.0
CGROUP_ROOT = "/sys/fs/cgroup"
MEMORY_STAT_KEYS = ("anon", "file", "shmem")
LIMIT_PROPERTIES = ("CPUQuotaPerSecUSec", "MemoryMax", "MemoryHigh", "CPUWeight", "IOWeight")


def parse_proc_stat(line: str) -> dict[str, int] | None:
    """The first line of /proc/stat: {busy, steal, total} in jiffies. busy is the time the CPUs ran
    something (user, nice, system, irq, softirq); steal is time the host gave to other machines;
    total includes idle and iowait. guest time is already inside user."""
    words = line.split()
    if not words or words[0] != "cpu" or len(words) < 9:
        return None
    user, nice, system, idle, iowait, irq, softirq, steal = (int(x) for x in words[1:9])
    return {"busy": user + nice + system + irq + softirq, "steal": steal,
            "total": user + nice + system + idle + iowait + irq + softirq + steal}


def parse_usage_usec(text: str) -> int | None:
    for line in text.splitlines():
        key, _, value = line.partition(" ")
        if key == "usage_usec" and value.strip().isdigit():
            return int(value)
    return None


def load_between(prev: Mapping[str, Any], cur: Mapping[str, Any], clk_tck: int, cpus: int) -> dict[str, Any] | None:
    """Percentages of the whole machine between two readings ({"stat": parse_proc_stat(...),
    "usage_usec": int | None}). None when no time passed."""
    d_total = cur["stat"]["total"] - prev["stat"]["total"]
    if d_total <= 0 or cpus <= 0:
        return None
    busy = 100.0 * (cur["stat"]["busy"] - prev["stat"]["busy"]) / d_total
    steal = 100.0 * (cur["stat"]["steal"] - prev["stat"]["steal"]) / d_total
    out: dict[str, Any] = {"machine_busy_pct": round(busy, 2), "steal_pct": round(steal, 2), "cpus": cpus}
    if cur.get("mem_available_kb") is not None:
        out["mem_available_kb"] = cur["mem_available_kb"]
    if cur.get("memory_bytes") is not None:
        out["service_memory_kb"] = cur["memory_bytes"] // 1024
    stat = cur.get("memory_stat") or {}
    if "anon" in stat:
        out["service_process_kb"] = stat["anon"] // 1024
    if "shmem" in stat:
        out["service_shared_kb"] = stat["shmem"] // 1024
    if "file" in stat and "shmem" in stat:
        out["service_file_cache_kb"] = max(0, stat["file"] - stat["shmem"]) // 1024
    if prev.get("usage_usec") is not None and cur.get("usage_usec") is not None:
        elapsed_s = d_total / (clk_tck * cpus)               # wall seconds the readings span
        service = 100.0 * (cur["usage_usec"] - prev["usage_usec"]) / 1e6 / (elapsed_s * cpus)
        out["service_pct"] = round(max(0.0, service), 2)
        out["other_pct"] = round(max(0.0, busy - service), 2)
    return out


def parse_reading(text: str) -> dict[str, Any]:
    """One reading (reading_command()): {"stat", "usage_usec", "mem_available_kb", "memory_bytes",
    "memory_stat": {anon, file, shmem} in bytes}; a figure that could not be read is None (or left
    out of memory_stat)."""
    lines = text.splitlines()
    stat = parse_proc_stat(lines[0]) if lines else None
    if stat is None:
        raise OSError("cannot read /proc/stat")
    out: dict[str, Any] = {"stat": stat, "usage_usec": parse_usage_usec(text), "mem_available_kb": None,
                           "memory_bytes": None, "memory_stat": {}}
    for line in lines[1:]:
        words = line.split()
        if len(words) == 3 and words[0] == "MEMSTAT" and words[1] in MEMORY_STAT_KEYS and words[2].isdigit():
            out["memory_stat"][words[1]] = int(words[2])
        elif line.startswith("MemAvailable:"):
            out["mem_available_kb"] = int(line.split()[1])
        elif line.startswith("MEMCUR ") and line.split()[1:2] and line.split()[1].isdigit():
            out["memory_bytes"] = int(line.split()[1])
    return out


def reading_command(cgroup_dir: str | None) -> str:
    cmd = "head -1 /proc/stat; grep '^MemAvailable:' /proc/meminfo"
    if cgroup_dir:
        cmd += (f"; cat {cgroup_dir}/cpu.stat 2>/dev/null; echo MEMCUR $(cat {cgroup_dir}/memory.current 2>/dev/null)"
                f"; grep -E '^(anon|file|shmem) ' {cgroup_dir}/memory.stat 2>/dev/null | sed 's/^/MEMSTAT /'")
    return cmd


def parse_machine(text: str) -> dict[str, Any]:
    """The output of machine_command(): {"cpus", "mem_kb", "limits": {property: value}}."""
    out: dict[str, Any] = {"cpus": None, "mem_kb": None, "limits": {}}
    for line in text.splitlines():
        if line.startswith("CPUS "):
            out["cpus"] = int(line.split()[1])
        elif line.startswith("MemTotal:"):
            out["mem_kb"] = int(line.split()[1])
        elif "=" in line:
            key, _, value = line.partition("=")
            if key in LIMIT_PROPERTIES:
                out["limits"][key] = value.strip()
    return out


def machine_command(service: str) -> str:
    props = " ".join(f"-p {p}" for p in LIMIT_PROPERTIES)
    return f"echo CPUS $(nproc); grep '^MemTotal:' /proc/meminfo; systemctl show {props} {service}"


async def machine_fingerprint(node: Node) -> dict[str, Any]:
    """The machine part of a calibration's fingerprint: CPU count, memory, the service's limits."""
    async with RemoteHost(node.ssh, connect_timeout_s=SSH_TIMEOUT_S) as host:
        text = (await host.run(machine_command(node.service), timeout_s=SSH_TIMEOUT_S)).stdout
    m = parse_machine(text)
    return {"machine": {"cpus": m["cpus"], "mem_kb": m["mem_kb"]}, "limits": m["limits"]}


class ServiceLoadSampler:
    """Emits service_load/sample every SAMPLE_INTERVAL_S (see the module docstring)."""

    def __init__(self, node: Node, stream: EventStream, interval_s: float = SAMPLE_INTERVAL_S) -> None:
        self.node, self.stream, self.interval_s = node, stream, interval_s
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="ServiceLoadSampler")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _read(self, host: RemoteHost, cgroup_dir: str | None) -> dict[str, Any]:
        text = (await host.run(reading_command(cgroup_dir), timeout_s=SSH_TIMEOUT_S, check=False)).stdout
        return parse_reading(text)

    async def _loop(self) -> None:
        while True:
            try:
                async with RemoteHost(self.node.ssh, connect_timeout_s=SSH_TIMEOUT_S) as host:
                    head = (await host.run(f"getconf CLK_TCK; nproc; systemctl show -p ControlGroup --value "
                                           f"{self.node.service}", timeout_s=SSH_TIMEOUT_S, check=False)).stdout.split()
                    clk_tck, cpus = int(head[0]), int(head[1])
                    cgroup_dir = f"{CGROUP_ROOT}{head[2]}" if len(head) > 2 and head[2].startswith("/") else None
                    if cgroup_dir is None:
                        self.stream.emit("service_load", "unavailable", node=self.node.name,
                                         error=f"no cgroup for {self.node.service}: the service's own CPU is not measured")
                    prev = await self._read(host, cgroup_dir)
                    while True:
                        await asyncio.sleep(self.interval_s)
                        cur = await self._read(host, cgroup_dir)
                        load = load_between(prev, cur, clk_tck, cpus)
                        if load is not None:
                            self.stream.emit("service_load", "sample", node=self.node.name, t_read=time.time(), **load)
                        prev = cur
            except (OSError, asyncssh.Error, TimeoutError, ValueError, IndexError) as exc:
                self.stream.emit("service_load", "unavailable", node=self.node.name, error=f"{type(exc).__name__}: {exc}"[:300])
            await asyncio.sleep(RECONNECT_PAUSE_S)
