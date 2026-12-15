"""OS/SSH-section driver for a full logical backup at peak (fault type logical_backup, NL-N-I06b).

The dump runs on the target as the cluster's OS user, over one SSH connection the driver keeps open
for as long as the dump runs; the command line and the tag on its sessions come from the database
adapter (adapters/postgresql/backup.py). It writes a directory of its own under the node's
backup_dir, named `resilience-backup-<time>-<pid>`, which is the only path the revert ever removes.

  preflight  the service runs; no tagged session and no dump directory of an earlier run is left;
             backup_dir is a directory the OS user can write; its filesystem has at least
             disk_guard_factor x expected_dump_fraction x the database's size free (the disk guard)
  inject     the dump started in the background; T0 once its tagged sessions are seen on the
             server -- otherwise the fault did not land
  progress   the job's state: running, exit status, duration, the end of its error output
  confirm    the tagged sessions were seen (the run's behaviour adds the disk and dead-row signals)
  revert     every tagged session ended (as the cluster's superuser), the job awaited, the dump
             directory removed and checked gone. Idempotent; works from the ledger's detail alone.
"""

from __future__ import annotations

import asyncio
import os
import posixpath
import shlex
import time
from collections.abc import Mapping
from typing import Any

from catalog.schema import Fault, LogicalBackup, Repeat
from resilience_tests.adapters.base import BaseDatabaseAdapter
from resilience_tests.control.profile import EnvProfile, Node
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultInjector, FaultNotLanded, register
from resilience_tests.execution.injectors.os_ssh import SSH_TIMEOUT_S
from resilience_tests.execution.remote import RemoteHost, privileged

q = shlex.quote

DUMP_PREFIX = "resilience-backup-"
SESSIONS_WAIT_S = 30.0          # inject: the dump's sessions must be on the server within this
SESSIONS_POLL_S = 0.5
JOB_BACKSTOP_S = 120.0          # the SSH command's own bound beyond the cap (the behaviour ends it at the cap)
END_WAIT_S = 30.0               # revert: how long the job may take to exit once its sessions ended
ERROR_TAIL_CHARS = 2000


def free_bytes(df_output: str) -> int | None:
    """Available bytes from `df -P -B1 <path>` output, or None when it cannot be read."""
    lines = df_output.strip().splitlines()
    fields = lines[-1].split() if len(lines) >= 2 else []
    return int(fields[3]) if len(fields) >= 4 and fields[3].isdigit() else None


def removable(dump_dir: str | None, backup_dir: str | None) -> str | None:
    """Why `dump_dir` must NOT be removed (None: it may). Only a directory directly inside the
    node's backup_dir whose name starts with DUMP_PREFIX is ever removed."""
    if not dump_dir or not backup_dir:
        return "no dump directory or no backup_dir is known"
    if not (dump_dir.startswith("/") and backup_dir.startswith("/")):
        return f"{dump_dir!r} or {backup_dir!r} is not an absolute path"
    norm, parent = posixpath.normpath(dump_dir), posixpath.normpath(backup_dir)
    if norm != dump_dir.rstrip("/") or posixpath.dirname(norm) != parent:
        return f"{dump_dir!r} is not directly inside {backup_dir!r}"
    if not posixpath.basename(norm).startswith(DUMP_PREFIX) or parent in ("/", ""):
        return f"{dump_dir!r} is not a dump directory of this harness ({DUMP_PREFIX}*)"
    return None


class OsSshLogicalBackupDriver(FaultInjector):
    fault_types = frozenset({"logical_backup"})
    driver_name = "os_ssh"

    def __init__(self, profile: EnvProfile, fault_type: str) -> None:
        super().__init__(profile, fault_type)
        self.plan: LogicalBackup | None = None
        self.cap_s: float | None = None
        self.dump_dir: str | None = None
        self._host: RemoteHost | None = None
        self._job: asyncio.Task[dict[str, Any]] | None = None
        self._started_mono_ns: int | None = None

    def configure(self, fault: Fault, repeat: Repeat | None, adapter: BaseDatabaseAdapter | None) -> None:
        super().configure(fault, repeat, adapter)
        self.plan = fault.logical_backup
        self.cap_s = None if fault.duration == "permanent" else float(fault.duration)

    async def _run(self, node: Node, argv: list[str], user: str | None = None, timeout_s: float = SSH_TIMEOUT_S) -> Any:
        async with RemoteHost(node.ssh) as host:
            return await host.run(privileged(node.ssh, argv, user=user), timeout_s=timeout_s, check=False)

    async def preflight(self, node: Node) -> dict[str, Any]:
        if self.plan is None:
            raise DriverNotAvailable("logical_backup needs the scenario's fault.logical_backup")
        backup_dir = node.backup_dir
        if not backup_dir or not backup_dir.startswith("/"):
            raise DriverNotAvailable(f"{node.name} has no backup_dir (infrastructure feature backup_scratch_dir)")
        async with RemoteHost(node.ssh) as host:
            active = (await host.run(f"systemctl is-active {q(node.service)}",
                                     timeout_s=SSH_TIMEOUT_S, check=False)).stdout.strip()
        if active != "active":
            raise DriverNotAvailable(f"{node.name}: service {node.service} is {active!r}")
        adapter = self._database_adapter(node)
        try:
            tools = await adapter.resolve_backup_tools()
        except RuntimeError as exc:
            raise DriverNotAvailable(str(exc)) from None
        left = await adapter.backup_sessions()
        if left:
            raise DriverNotAvailable(f"{len(left)} session(s) of an earlier backup are still on the server; "
                                     "run the kill switch first")
        writable = await self._run(node, ["/usr/bin/test", "-d", backup_dir, "-a", "-w", backup_dir], user=node.os_user)
        if writable.exit_status != 0:
            raise DriverNotAvailable(f"{backup_dir} on {node.name} is not a directory {node.os_user} can write "
                                     "(the operator creates it once: infrastructure feature backup_scratch_dir)")
        listing = await self._run(node, ["/usr/bin/ls", "-1", backup_dir], user=node.os_user)
        earlier = [n for n in listing.stdout.split() if n.startswith(DUMP_PREFIX)]
        if earlier:
            raise DriverNotAvailable(f"dump directories of an earlier run are left in {backup_dir}: {earlier[:3]}; "
                                     "run the kill switch first")
        df = await self._run(node, ["/usr/bin/df", "-P", "-B1", backup_dir])
        free = free_bytes(df.stdout) if df.exit_status == 0 else None
        db_bytes = await adapter.database_bytes()
        needed = int(self.plan.disk_guard_factor * self.plan.expected_dump_fraction * db_bytes)
        if free is None:
            raise DriverNotAvailable(f"the free space of {backup_dir} on {node.name} could not be read")
        if free < needed:
            raise DriverNotAvailable(
                f"disk guard: {free / 1e9:.1f} GB free under {backup_dir}, the dump needs {needed / 1e9:.1f} GB "
                f"({self.plan.disk_guard_factor:g} x {self.plan.expected_dump_fraction:g} x the database's "
                f"{db_bytes / 1e9:.1f} GB)")
        self.dump_dir = posixpath.join(posixpath.normpath(backup_dir),
                                       f"{DUMP_PREFIX}{time.strftime('%Y%m%dT%H%M%S')}-{os.getpid()}")
        return {"service": node.service, "tools": list(tools), "backup_dir": backup_dir, "dump_dir": self.dump_dir,
                "free_bytes": free,
                "database_bytes": db_bytes, "needed_bytes": needed, "plan": self.plan.model_dump()}

    async def _job_body(self, command: str, timeout_s: float) -> dict[str, Any]:
        assert self._host is not None
        out: dict[str, Any] = {"command": command}
        try:
            r = await self._host.run(command, timeout_s=timeout_s, check=False)
            out.update(exit_status=r.exit_status, stderr_tail=(r.stderr or "")[-ERROR_TAIL_CHARS:])
        except Exception as exc:  # noqa: BLE001 -- the job's end is the evidence; never raised into the run
            out.update(exit_status=None, error=f"{type(exc).__name__}: {exc}"[:500])
        out["ended_mono_ns"] = time.monotonic_ns()
        return out

    async def inject(self, node: Node) -> dict[str, Any]:
        if self.plan is None or self.dump_dir is None:
            raise DriverNotAvailable("logical_backup: preflight did not run")
        adapter = self._database_adapter(node)
        command = adapter.backup_dump_command(self.dump_dir, self.plan.jobs)
        self._host = RemoteHost(node.ssh)
        await self._host.connect()
        self._started_mono_ns = time.monotonic_ns()
        self._job = asyncio.create_task(self._job_body(command, (self.cap_s or 3600.0) + JOB_BACKSTOP_S),
                                        name="logical-backup")
        deadline = time.monotonic() + SESSIONS_WAIT_S
        seen: list[dict[str, Any]] = []
        while time.monotonic() < deadline and not self._job.done():
            seen = await adapter.backup_sessions()
            if seen:
                break
            await asyncio.sleep(SESSIONS_POLL_S)
        if not seen:
            ended = self._job.result() if self._job.done() else None
            detail = {"dump_dir": self.dump_dir, "command": command, "job": ended}
            if not self._job.done():
                await self.revert(node, {"preflight": {"dump_dir": self.dump_dir}})
            raise FaultNotLanded("the backup's sessions were never seen on the server"
                                 + (f": the dump ended with {ended.get('exit_status')} {ended.get('stderr_tail') or ended.get('error') or ''}"[:400]
                                    if ended else f" within {SESSIONS_WAIT_S:g} s"), detail)
        return {"action": "logical_backup", "dump_dir": self.dump_dir, "command": command, "jobs": self.plan.jobs,
                "sessions_seen": len(seen), "t0_mono_ns": time.monotonic_ns(),
                "job_started_mono_ns": self._started_mono_ns}

    async def progress(self, node: Node) -> dict[str, Any]:
        if self._job is None:
            return {"running": False, "started": False}
        if not self._job.done():
            return {"running": True, "started_mono_ns": self._started_mono_ns, "dump_dir": self.dump_dir}
        out = dict(self._job.result())
        out.update(running=False, started_mono_ns=self._started_mono_ns, dump_dir=self.dump_dir)
        if self._started_mono_ns is not None:
            out["duration_s"] = round((out["ended_mono_ns"] - self._started_mono_ns) / 1e9, 3)
        return out

    async def confirm(self, node: Node, detail: Mapping[str, Any]) -> dict[str, Any]:
        seen = int(((detail.get("inject") or {}).get("sessions_seen")) or 0)
        return {"fault_confirmed": seen > 0, "sessions_seen": seen}

    async def revert(self, node: Node, detail: Mapping[str, Any] | None = None) -> dict[str, Any]:
        detail = detail or {}
        dump_dir = ((detail.get("inject") or {}).get("dump_dir") or (detail.get("preflight") or {}).get("dump_dir")
                    or self.dump_dir)
        out: dict[str, Any] = {"dump_dir": dump_dir}
        try:
            out["sessions_ended"] = await self._database_adapter(node).end_backup_sessions()
        except Exception as exc:  # noqa: BLE001 -- recorded; the leftovers are read back separately
            out["sessions_error"] = f"{type(exc).__name__}: {exc}"[:300]
        if self._job is not None and not self._job.done():
            try:
                await asyncio.wait_for(asyncio.shield(self._job), timeout=END_WAIT_S)
            except (TimeoutError, asyncio.TimeoutError):
                self._job.cancel()
                out["job_cancelled"] = True
        if self._host is not None:
            await self._host.close()
            self._host = None
        why_not = removable(dump_dir, node.backup_dir)
        if why_not is not None:
            out["dump_dir_removed"] = None if not dump_dir else False
            out["not_removed"] = why_not
            return out
        await self._run(node, ["/usr/bin/rm", "-rf", "--", dump_dir], user=node.os_user, timeout_s=300.0)
        out["dump_dir_removed"] = await self.dump_dir_absent(node, dump_dir)
        return out

    async def dump_dir_absent(self, node: Node, dump_dir: str) -> bool | None:
        """Whether the dump directory is gone, read from its parent's listing (None: unreadable --
        never taken as gone)."""
        listing = await self._run(node, ["/usr/bin/ls", "-1", posixpath.dirname(dump_dir)], user=node.os_user)
        if listing.exit_status != 0:
            return None
        return posixpath.basename(dump_dir) not in listing.stdout.split()


register("os_ssh", OsSshLogicalBackupDriver)
