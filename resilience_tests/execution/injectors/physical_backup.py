"""OS/SSH-section driver for a full physical backup at peak with WAL archiving (fault type
physical_backup, NL-N-I06a).

The backup runs on the target as the cluster's OS user, over one SSH connection the driver keeps
open for as long as it runs; the command line comes from the database adapter
(adapters/postgresql/physical_backup.py), the tool and its stanza from the node
(node.physical_backup). The WAL archiving it depends on is not this driver's: it is applied and
restored like a scenario's server settings (FaultBehaviour.environment_server_settings).

  preflight  the service runs; no session of an earlier backup and no restore directory of an
             earlier run is left; the repository's filesystem has at least disk_guard_factor x
             (expected_backup_fraction + expected_archive_fraction) x the database's size free, and
             the restore directory's at least disk_guard_factor x the database's size (the disk
             guards); the restore directory is one the OS user can write
  inject     the backup started in the background, labelled with this run's token; T0 once its
             sessions are seen on the server -- otherwise the fault did not land
  progress   the job's state: running, exit status, duration, the end of its error output
  confirm    the backup's sessions were seen (the run's behaviour adds the disk and archive signals)
  revert     every session of the backup ended (as the cluster's superuser), the job awaited, a
             server left running on the restore copy stopped, and the run's own restore directory
             (`resilience-restore-<token>` directly inside restore_dir) removed and checked gone.
             Idempotent; works from the ledger's detail alone. The backup itself stays in the
             repository: the stanza's retention (set by the operator) expires it.
"""

from __future__ import annotations

import asyncio
import math
import os
import posixpath
import shlex
import time
from collections.abc import Mapping
from typing import Any

from catalog.schema import Fault, PhysicalBackup, Repeat
from resilience_tests.adapters.base import BaseDatabaseAdapter
from resilience_tests.control.profile import EnvProfile, Node
from resilience_tests.execution.injectors.backup import free_bytes
from resilience_tests.execution.injectors.base import DriverNotAvailable, FaultInjector, FaultNotLanded, register
from resilience_tests.execution.injectors.os_ssh import SSH_TIMEOUT_S
from resilience_tests.execution.remote import RemoteHost, privileged

RESTORE_PREFIX = "resilience-restore-"
SESSIONS_WAIT_S = 60.0          # inject: the backup's sessions must be on the server within this
SESSIONS_POLL_S = 0.5
JOB_BACKSTOP_S = 120.0          # the SSH command's own bound beyond the cap (the behaviour ends it at the cap)
END_WAIT_S = 60.0               # revert: how long the job may take to exit once its sessions ended
ERROR_TAIL_CHARS = 2000
TASKSET = "/usr/bin/taskset"    # util-linux: the CPU limit (cpu_share) pins the backup's processes
NPROC = "/usr/bin/nproc"
TRUE = "/usr/bin/true"
AFFINITY_WAIT_S = 15.0          # inject: the backup's processes must be found within this


def allowed_cpus(cores: int, share: float) -> tuple[int, str]:
    """The cores a backup limited to `share` of `cores` may use: at least one, the highest-numbered
    (core 0 takes most interrupts). (how many, taskset's list)."""
    n = max(1, math.floor(cores * share + 1e-9))
    first = cores - n
    return n, (str(first) if n == 1 else f"{first}-{cores - 1}")


def parse_cpu_list(text: str) -> set[int]:
    """taskset's list ("6,7", "6-7", "0-3,6") as a set; ValueError on anything else."""
    out: set[int] = set()
    for part in text.strip().split(","):
        lo, _, hi = part.partition("-")
        out.update(range(int(lo), int(hi or lo) + 1))
    return out


def parse_affinities(text: str) -> list[dict[str, Any]]:
    """`taskset -cp <pid>` lines: "pid 123's current affinity list: 6,7" -> [{pid, cpus}]."""
    out = []
    for line in text.splitlines():
        head, sep, cpus = line.partition("current affinity list:")
        if not sep:
            continue
        pid = "".join(ch for ch in head.split("'")[0] if ch.isdigit())
        try:
            out.append({"pid": int(pid), "cpus": sorted(parse_cpu_list(cpus))})
        except ValueError:
            continue
    return out


def removable(path: str | None, parent: str | None, prefix: str = RESTORE_PREFIX) -> str | None:
    """Why `path` must NOT be removed (None: it may). Only a directory directly inside `parent` whose
    name starts with `prefix` is ever removed."""
    if not path or not parent:
        return "no directory or no parent directory is known"
    if not (path.startswith("/") and parent.startswith("/")):
        return f"{path!r} or {parent!r} is not an absolute path"
    norm, par = posixpath.normpath(path), posixpath.normpath(parent)
    if norm != path.rstrip("/") or posixpath.dirname(norm) != par:
        return f"{path!r} is not directly inside {parent!r}"
    if not posixpath.basename(norm).startswith(prefix) or par in ("/", ""):
        return f"{path!r} is not a directory of this harness ({prefix}*)"
    return None


class OsSshPhysicalBackupDriver(FaultInjector):
    fault_types = frozenset({"physical_backup"})
    driver_name = "os_ssh"

    def __init__(self, profile: EnvProfile, fault_type: str) -> None:
        super().__init__(profile, fault_type)
        self.plan: PhysicalBackup | None = None
        self.cap_s: float | None = None
        self.token: str | None = None
        self.restore_path: str | None = None
        self.cpus: str | None = None              # cpu_share: taskset's list of the cores the backup may use
        self.process_max: int | None = None
        self._host: RemoteHost | None = None
        self._job: asyncio.Task[dict[str, Any]] | None = None
        self._started_mono_ns: int | None = None
        self._started_wall_s: float | None = None

    def configure(self, fault: Fault, repeat: Repeat | None, adapter: BaseDatabaseAdapter | None) -> None:
        super().configure(fault, repeat, adapter)
        self.plan = fault.physical_backup
        self.cap_s = None if fault.duration == "permanent" else float(fault.duration)

    async def _run(self, node: Node, argv: list[str], user: str | None = None, timeout_s: float = SSH_TIMEOUT_S) -> Any:
        async with RemoteHost(node.ssh) as host:
            return await host.run(privileged(node.ssh, argv, user=user), timeout_s=timeout_s, check=False)

    async def _free(self, node: Node, path: str) -> int | None:
        df = await self._run(node, ["/usr/bin/df", "-P", "-B1", path], user=node.os_user)
        return free_bytes(df.stdout) if df.exit_status == 0 else None

    async def preflight(self, node: Node) -> dict[str, Any]:
        if self.plan is None:
            raise DriverNotAvailable("physical_backup needs the scenario's fault.physical_backup")
        setup = node.physical_backup
        if setup is None:
            raise DriverNotAvailable(f"{node.name} has no physical_backup setup (infrastructure feature physical_backup_repo)")
        async with RemoteHost(node.ssh) as host:
            active = (await host.run(f"systemctl is-active {shlex.quote(node.service)}", timeout_s=SSH_TIMEOUT_S,
                                     check=False)).stdout.strip()
        if active != "active":
            raise DriverNotAvailable(f"{node.name}: service {node.service} is {active!r}")
        adapter = self._database_adapter(node)
        left = await adapter.physical_backup_sessions()
        if left:
            raise DriverNotAvailable(f"{len(left)} session(s) of an earlier backup are still on the server; "
                                     "run the kill switch first")
        writable = await self._run(node, ["/usr/bin/test", "-d", setup.restore_dir, "-a", "-w", setup.restore_dir],
                                   user=node.os_user)
        if writable.exit_status != 0:
            raise DriverNotAvailable(f"{setup.restore_dir} on {node.name} is not a directory {node.os_user} can write "
                                     "(the operator creates it once: infrastructure feature physical_backup_repo)")
        listing = await self._run(node, ["/usr/bin/ls", "-1", setup.restore_dir], user=node.os_user)
        earlier = [n for n in listing.stdout.split() if n.startswith(RESTORE_PREFIX)]
        if earlier:
            raise DriverNotAvailable(f"restore directories of an earlier run are left in {setup.restore_dir}: "
                                     f"{earlier[:3]}; run the kill switch first")
        db_bytes = await adapter.database_bytes()
        p = self.plan
        repo_needed = math.ceil(round(p.disk_guard_factor * (p.expected_backup_fraction + p.expected_archive_fraction) * db_bytes, 3))
        restore_needed = math.ceil(round(p.disk_guard_factor * db_bytes, 3))
        repo_free = await self._free(node, setup.repo_dir)
        restore_free = await self._free(node, setup.restore_dir)
        if repo_free is None or restore_free is None:
            raise DriverNotAvailable(f"the free space of {setup.repo_dir} or {setup.restore_dir} on {node.name} "
                                     "could not be read")
        same_fs = await self._same_filesystem(node, setup.repo_dir, setup.restore_dir)
        if same_fs and repo_free < repo_needed + restore_needed:
            raise DriverNotAvailable(
                f"disk guard: {repo_free / 1e9:.1f} GB free for the repository and the restore check (one "
                f"filesystem), they need {(repo_needed + restore_needed) / 1e9:.1f} GB")
        if repo_free < repo_needed:
            raise DriverNotAvailable(
                f"disk guard: {repo_free / 1e9:.1f} GB free under {setup.repo_dir}, the backup and its WAL archive "
                f"need {repo_needed / 1e9:.1f} GB ({p.disk_guard_factor:g} x ({p.expected_backup_fraction:g} + "
                f"{p.expected_archive_fraction:g}) x the database's {db_bytes / 1e9:.1f} GB)")
        if restore_free < restore_needed:
            raise DriverNotAvailable(
                f"disk guard: {restore_free / 1e9:.1f} GB free under {setup.restore_dir}, the restore check needs "
                f"{restore_needed / 1e9:.1f} GB ({p.disk_guard_factor:g} x the database's {db_bytes / 1e9:.1f} GB)")
        cpu = await self._cpu_limit(node) if p.cpu_share is not None else {}
        self.cpus = cpu.get("cpus")
        self.process_max = p.process_max if p.process_max is not None else cpu["cores_allowed"]
        self.token = f"{time.strftime('%Y%m%dT%H%M%S')}-{os.getpid()}"
        self.restore_path = posixpath.join(posixpath.normpath(setup.restore_dir), f"{RESTORE_PREFIX}{self.token}")
        return {"service": node.service, "stanza": setup.stanza, "repo_dir": setup.repo_dir,
                "restore_dir": setup.restore_dir, "restore_path": self.restore_path, "token": self.token,
                "repo_free_bytes": repo_free, "restore_free_bytes": restore_free, "same_filesystem": same_fs,
                "database_bytes": db_bytes, "repo_needed_bytes": repo_needed, "restore_needed_bytes": restore_needed,
                "process_max": self.process_max, "cpu_limit": cpu or None, "plan": p.model_dump()}

    async def _cpu_limit(self, node: Node) -> dict[str, Any]:
        """cpu_share: the target's cores (read, never assumed), the cores the backup may use, and proof
        that the cluster's OS user can run a program under taskset -- refused before the fault otherwise."""
        assert self.plan is not None and self.plan.cpu_share is not None
        async with RemoteHost(node.ssh) as host:
            r = await host.run(NPROC + " --all", timeout_s=SSH_TIMEOUT_S, check=False)
        try:
            cores = int(r.stdout.strip())
        except ValueError:
            raise DriverNotAvailable(f"the CPU cores of {node.name} could not be read: {(r.stderr or r.stdout).strip()[:200]}") from None
        n, cpus = allowed_cpus(cores, self.plan.cpu_share)
        probe = await self._run(node, [TASKSET, "-c", cpus, TRUE], user=node.os_user)
        if probe.exit_status != 0:
            raise DriverNotAvailable(f"{node.os_user} cannot run a program under {TASKSET} on {node.name} (needed for "
                                     f"the CPU limit): {(probe.stderr or probe.stdout).strip()[:300]}")
        return {"cores_total": cores, "cores_allowed": n, "cpus": cpus, "share": self.plan.cpu_share}

    async def _affinities(self, node: Node) -> dict[str, Any]:
        """The CPU affinity of every backup process of the tool now (its main process and workers, the
        cluster's OS user's; archive-push processes are not the backup's). Read as the SSH user: reading
        a process's affinity needs no rights."""
        setup = node.physical_backup
        assert setup is not None and self.cpus is not None
        pattern = f"{posixpath.basename(setup.tool)}.* backup(:[a-z]+)?( |$)"
        command = (f"for p in $(pgrep -u {shlex.quote(node.os_user)} -f {shlex.quote(pattern)}); "
                   f"do {TASKSET} -cp $p 2>/dev/null; done")
        allowed = sorted(parse_cpu_list(self.cpus))
        found: list[dict[str, Any]] = []
        deadline = time.monotonic() + AFFINITY_WAIT_S
        while True:
            async with RemoteHost(node.ssh) as host:
                r = await host.run(command, timeout_s=SSH_TIMEOUT_S, check=False)
            found = parse_affinities(r.stdout or "")
            if found or time.monotonic() >= deadline:
                break
            await asyncio.sleep(1.0)
        return {"allowed": allowed, "processes": found,
                "limited": bool(found) and all(f["cpus"] == allowed for f in found)}

    async def _same_filesystem(self, node: Node, a: str, b: str) -> bool:
        """Whether two paths are on one filesystem (then the guards add up). Unreadable: assumed one."""
        out = await self._run(node, ["/usr/bin/stat", "-c", "%d", a, b], user=node.os_user)
        ids = out.stdout.split() if out.exit_status == 0 else []
        return len(ids) != 2 or ids[0] == ids[1]

    async def _job_body(self, command: str, timeout_s: float) -> dict[str, Any]:
        assert self._host is not None
        out: dict[str, Any] = {"command": command}
        try:
            r = await self._host.run(command, timeout_s=timeout_s, check=False)
            out.update(exit_status=r.exit_status, stderr_tail=((r.stderr or "") + (r.stdout or ""))[-ERROR_TAIL_CHARS:])
        except Exception as exc:  # noqa: BLE001 -- the job's end is the evidence; never raised into the run
            out.update(exit_status=None, error=f"{type(exc).__name__}: {exc}"[:500])
        out["ended_mono_ns"] = time.monotonic_ns()
        return out

    async def inject(self, node: Node) -> dict[str, Any]:
        if self.plan is None or self.token is None:
            raise DriverNotAvailable("physical_backup: preflight did not run")
        adapter = self._database_adapter(node)
        prefix = [TASKSET, "-c", self.cpus] if self.cpus else []
        command = adapter.physical_backup_command(self.token, self.process_max, prefix)
        self._host = RemoteHost(node.ssh)
        await self._host.connect()
        self._started_mono_ns, self._started_wall_s = time.monotonic_ns(), time.time()
        self._job = asyncio.create_task(self._job_body(command, (self.cap_s or 3600.0) + JOB_BACKSTOP_S),
                                        name="physical-backup")
        deadline = time.monotonic() + SESSIONS_WAIT_S
        seen: list[dict[str, Any]] = []
        while time.monotonic() < deadline and not self._job.done():
            seen = await adapter.physical_backup_sessions()
            if seen:
                break
            await asyncio.sleep(SESSIONS_POLL_S)
        if not seen:
            ended = self._job.result() if self._job.done() else None
            detail = {"restore_path": self.restore_path, "token": self.token, "command": command, "job": ended}
            if not self._job.done():
                await self.revert(node, {"preflight": {"restore_path": self.restore_path}})
            raise FaultNotLanded("the backup's sessions were never seen on the server"
                                 + (f": the backup ended with {ended.get('exit_status')} "
                                    f"{ended.get('stderr_tail') or ended.get('error') or ''}"[:400]
                                    if ended else f" within {SESSIONS_WAIT_S:g} s"), detail)
        cpu_limit = await self._affinities(node) if self.cpus else None
        return {"action": "physical_backup", "token": self.token, "restore_path": self.restore_path,
                "command": command, "process_max": self.process_max, "cpu_limit": cpu_limit, "sessions_seen": len(seen),
                "t0_mono_ns": time.monotonic_ns(), "job_started_mono_ns": self._started_mono_ns,
                "job_started_wall_s": self._started_wall_s}

    async def progress(self, node: Node) -> dict[str, Any]:
        base = {"started_mono_ns": self._started_mono_ns, "started_wall_s": self._started_wall_s,
                "token": self.token, "restore_path": self.restore_path}
        if self._job is None:
            return {"running": False, "started": False}
        if not self._job.done():
            return {"running": True, **base}
        out = dict(self._job.result())
        out.update(running=False, **base)
        if self._started_mono_ns is not None:
            out["duration_s"] = round((out["ended_mono_ns"] - self._started_mono_ns) / 1e9, 3)
        return out

    async def confirm(self, node: Node, detail: Mapping[str, Any]) -> dict[str, Any]:
        inject = detail.get("inject") or {}
        seen = int(inject.get("sessions_seen") or 0)
        return {"fault_confirmed": seen > 0, "sessions_seen": seen, "cpu_limit": inject.get("cpu_limit")}

    async def revert(self, node: Node, detail: Mapping[str, Any] | None = None) -> dict[str, Any]:
        detail = detail or {}
        path = ((detail.get("inject") or {}).get("restore_path") or (detail.get("preflight") or {}).get("restore_path")
                or self.restore_path)
        out: dict[str, Any] = {"restore_path": path}
        adapter = self._database_adapter(node)
        try:
            out["sessions_ended"] = await adapter.end_physical_backup_sessions()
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
        setup = node.physical_backup
        why_not = removable(path, setup.restore_dir if setup else None)
        if why_not is not None:
            out["restore_removed"] = None if not path else False
            out["not_removed"] = why_not
            return out
        try:
            out["restore_server"] = await adapter.stop_restore_server(path)
        except Exception as exc:  # noqa: BLE001 -- recorded; the directory is still removed below
            out["restore_server"] = {"error": f"{type(exc).__name__}: {exc}"[:300]}
        await self._run(node, ["/usr/bin/rm", "-rf", "--", path], user=node.os_user, timeout_s=600.0)
        out["restore_removed"] = await self.restore_absent(node, path)
        return out

    async def restore_absent(self, node: Node, path: str) -> bool | None:
        """Whether the restore directory is gone, read from its parent's listing (None: unreadable --
        never taken as gone)."""
        listing = await self._run(node, ["/usr/bin/ls", "-1", posixpath.dirname(path)], user=node.os_user)
        if listing.exit_status != 0:
            return None
        return posixpath.basename(path) not in listing.stdout.split()


register("os_ssh", OsSshPhysicalBackupDriver)
