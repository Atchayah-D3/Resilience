"""The 1-second samplers of fault type resource_limit (NL-N-E01, spec 015): the database unit's cgroup
counters over one held SSH connection, and the health probe (a new connection and SELECT 1). Each
reading that cannot be taken is recorded as unavailable, never as a number."""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any

from resilience_tests.execution import cgroup
from resilience_tests.execution.injectors.os_ssh import SSH_TIMEOUT_S
from resilience_tests.execution.injectors.resource_limit import SYSTEMCTL
from resilience_tests.execution.remote import RemoteHost

SOURCE = "resource_limit"
SAMPLE_INTERVAL_S = 1.0
SAMPLE_RETRY_S = 2.0
PROBE_INTERVAL_S = 1.0


class _Loop:
    name = "loop"
    interval_s = 1.0

    def __init__(self, stream: Any) -> None:
        self.stream = stream
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name=f"resource-limit-{self.name}")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self.close()

    async def close(self) -> None:
        """Release what the loop holds (a connection)."""

    async def read(self) -> tuple[str, dict[str, Any]]:
        raise NotImplementedError

    async def _loop(self) -> None:
        due = time.monotonic()
        while True:
            try:
                kind, data = await self.read()
                data["late_s"] = round(max(0.0, time.monotonic() - due), 3)
                self.stream.emit(SOURCE, kind, **data)
                due += self.interval_s
                await asyncio.sleep(max(0.0, due - time.monotonic()))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 -- evidence; retried, never a number
                self.stream.emit(SOURCE, f"{self.name}_unavailable", error=f"{type(exc).__name__}: {exc}"[:300])
                await self.close()
                await asyncio.sleep(SAMPLE_RETRY_S)
                due = time.monotonic()


class CgroupSampler(_Loop):
    """The unit's cpu.stat and io.stat and the host's CPU line every second, over ONE SSH connection
    held open (a connection per second would cost more than the reading)."""

    name, interval_s = "cgroup", SAMPLE_INTERVAL_S

    def __init__(self, node: Any, stream: Any) -> None:
        super().__init__(stream)
        self.node = node
        self._host: RemoteHost | None = None
        self._command: str | None = None

    async def close(self) -> None:
        if self._host is not None:
            with contextlib.suppress(Exception):
                await self._host.close()
        self._host, self._command = None, None

    async def read(self) -> tuple[str, dict[str, Any]]:
        if self._host is None:
            self._host = RemoteHost(self.node.ssh)
            await self._host.connect()
        if self._command is None:
            r = await self._host.run(f"{SYSTEMCTL} show -p ControlGroup --value {self.node.service}",
                                     timeout_s=SSH_TIMEOUT_S, check=False)
            group = r.stdout.strip()
            if not group:
                raise RuntimeError(f"the unit {self.node.service} has no ControlGroup (is it running?)")
            self._command = cgroup.sample_command(cgroup.cgroup_dir(group))
        r = await self._host.run(self._command, timeout_s=SSH_TIMEOUT_S, check=False)
        if r.exit_status != 0:
            self._command = None
            raise RuntimeError(f"cgroup sample failed (exit {r.exit_status}): {(r.stderr or r.stdout).strip()[:200]}")
        return "cgroup", cgroup.parse_sample(r.stdout)


class HealthProbe(_Loop):
    """The health check: a new connection and SELECT 1, every second, timed as a whole."""

    name, interval_s = "probe", PROBE_INTERVAL_S

    def __init__(self, adapter: Any, stream: Any) -> None:
        super().__init__(stream)
        self.adapter = adapter

    async def read(self) -> tuple[str, dict[str, Any]]:
        started = time.monotonic()
        result = await self.adapter.probe_connect()
        return "probe", {"ok": bool(result.get("ok")), "probe_s": round(time.monotonic() - started, 6),
                         "connect_s": result.get("connect_s"), "error": result.get("error")}
