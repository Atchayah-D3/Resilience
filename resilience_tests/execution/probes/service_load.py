"""The target machine's CPU, split into the database service's own share and everything else
(specs/011-calibrated-normal): who else loads the machine while a calibration or a baseline runs.

Every SAMPLE_INTERVAL_S, over one SSH session, without root:

  /proc/stat       the machine's busy and steal time (first line, jiffies since boot)
  cpu.stat         the database service's own CPU time (its cgroup v2 `usage_usec`; the cgroup is
                   named by `systemctl show -p ControlGroup --value <service>`)

and emits service_load/sample {machine_busy_pct, steal_pct, service_pct, other_pct, cpus}: busy and
steal as % of the whole machine (all cores), the service's CPU in the same unit, and other = busy
minus the service (the second database, the mail tool, the harness's own SSH sessions ...). Emits
service_load/unavailable {error} once per failure; a figure it cannot read is left out, never 0.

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
    if prev.get("usage_usec") is not None and cur.get("usage_usec") is not None:
        elapsed_s = d_total / (clk_tck * cpus)               # wall seconds the readings span
        service = 100.0 * (cur["usage_usec"] - prev["usage_usec"]) / 1e6 / (elapsed_s * cpus)
        out["service_pct"] = round(max(0.0, service), 2)
        out["other_pct"] = round(max(0.0, busy - service), 2)
    return out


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

    async def _read(self, host: RemoteHost, cgroup_file: str | None) -> dict[str, Any]:
        cmd = "head -1 /proc/stat" + (f"; cat {cgroup_file} 2>/dev/null" if cgroup_file else "")
        text = (await host.run(cmd, timeout_s=SSH_TIMEOUT_S, check=False)).stdout
        lines = text.splitlines()
        stat = parse_proc_stat(lines[0]) if lines else None
        if stat is None:
            raise OSError("cannot read /proc/stat")
        return {"stat": stat, "usage_usec": parse_usage_usec("\n".join(lines[1:])) if cgroup_file else None}

    async def _loop(self) -> None:
        while True:
            try:
                async with RemoteHost(self.node.ssh, connect_timeout_s=SSH_TIMEOUT_S) as host:
                    head = (await host.run(f"getconf CLK_TCK; nproc; systemctl show -p ControlGroup --value "
                                           f"{self.node.service}", timeout_s=SSH_TIMEOUT_S, check=False)).stdout.split()
                    clk_tck, cpus = int(head[0]), int(head[1])
                    cgroup_file = f"{CGROUP_ROOT}{head[2]}/cpu.stat" if len(head) > 2 and head[2].startswith("/") else None
                    if cgroup_file is None:
                        self.stream.emit("service_load", "unavailable", node=self.node.name,
                                         error=f"no cgroup for {self.node.service}: the service's own CPU is not measured")
                    prev = await self._read(host, cgroup_file)
                    while True:
                        await asyncio.sleep(self.interval_s)
                        cur = await self._read(host, cgroup_file)
                        load = load_between(prev, cur, clk_tck, cpus)
                        if load is not None:
                            self.stream.emit("service_load", "sample", node=self.node.name, t_read=time.time(), **load)
                        prev = cur
            except (OSError, asyncssh.Error, TimeoutError, ValueError, IndexError) as exc:
                self.stream.emit("service_load", "unavailable", node=self.node.name, error=f"{type(exc).__name__}: {exc}"[:300])
            await asyncio.sleep(RECONNECT_PAUSE_S)
