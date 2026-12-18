"""PostgreSQL side of NL-N-I06a, a full physical backup at peak with WAL archiving (fault type
physical_backup).

The tool is the environment's (node.physical_backup: pgBackRest on the lab), with a stanza for this
cluster that the operator created once. Everything runs on the target as the cluster's OS user,
over SSH, never through a shell the harness builds (remote.privileged), and no password is stored
anywhere (the lab's `local ... trust`, as for pg_amcheck).

  archiving   archive_mode = on, archive_command = '<tool> --stanza=<s> archive-push %p' -- applied
              and restored by the run like a scenario's server_settings (a restart: archive_mode
              is a postmaster setting)
  backup      `<tool> --stanza=<s> --type=full --start-fast --process-max=<n>
              --annotation=resilience-run=<run id> backup`; its database sessions carry the tool's
              own application_name ('pgBackRest [backup]'), which is how the run sees them and how
              cleanup and the kill switch end exactly them
  listed      `<tool> --stanza=<s> --output=json info`: the backup with the run's annotation
  verified    `<tool> --stanza=<s> verify`: every file in the repository against its checksum
  restorable  `<tool> --stanza=<s> --set=<label> --pg1-path=<scratch> --type=immediate
              --target-action=promote --archive-mode=off restore`, then the engine's own server
              started on the scratch copy on node.physical_backup.restore_port, local socket in the
              scratch directory only, archiving off, small memory; read once its recovery has ended

The restored server is stopped by the caller (the driver's revert, which the kill switch also
runs), and its directory removed there -- never here.
"""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from resilience_tests.adapters.base import PhysicalBackupSupport
from resilience_tests.execution.remote import RemoteHost, privileged

if TYPE_CHECKING:
    from resilience_tests.adapters.postgresql.host import PostgreSQLCore
else:
    PostgreSQLCore = object

PHYSICAL_BACKUP_APP_PREFIX = "pgBackRest"        # the tool's own application_name: 'pgBackRest [backup]'
ANNOTATION_KEY = "resilience-run"
SESSIONS_SQL = ("SELECT pid, state, application_name FROM pg_stat_activity "
                f"WHERE application_name LIKE '{PHYSICAL_BACKUP_APP_PREFIX}%' AND pid <> pg_backend_pid() ORDER BY pid")
END_SESSIONS_SQL = ("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                    f"WHERE application_name LIKE '{PHYSICAL_BACKUP_APP_PREFIX}%' AND pid <> pg_backend_pid()")
ARCHIVER_SQL = "SELECT archived_count, failed_count, last_failed_wal FROM pg_stat_archiver"
WAL_SQL = "SELECT coalesce(sum(size), 0)::bigint, pg_size_bytes(current_setting('max_wal_size')) FROM pg_ls_waldir()"
WAL_SETTINGS = ("max_wal_size", "checkpoint_timeout", "wal_level", "archive_timeout")
COMMAND_TIMEOUT_S = 120.0
STOP_TIMEOUT_S = 120
# the restored server: small, local only, never archiving, never a standby
RESTORE_SERVER_OPTIONS = ("-c listen_addresses=localhost -c shared_buffers=128MB -c max_connections=20 "
                          "-c hot_standby=off -c archive_mode=off -c max_wal_senders=0 -c max_replication_slots=0 "
                          "-c cluster_name=resilience-restore-check")
RESTORE_LOG = "restore-check.log"


class PhysicalBackupMixin(PhysicalBackupSupport, PostgreSQLCore):

    def _setup(self) -> Any:
        setup = self.node.physical_backup
        if setup is None:
            raise RuntimeError(f"{self.node.name} has no physical_backup setup (infrastructure feature physical_backup_repo)")
        return setup

    def _tool(self, *args: str, prefix: Sequence[str] = ()) -> str:
        """One run of the node's backup tool on the target, as the cluster's OS user (under `prefix`)."""
        setup = self._setup()
        argv = [setup.tool] + ([f"--config={setup.config}"] if setup.config else []) + [f"--stanza={setup.stanza}", *args]
        return privileged(self.node.ssh, [*prefix, *argv], user=self.node.os_user, cwd="/tmp")

    async def _remote(self, command: str, timeout_s: float) -> Any:
        async with RemoteHost(self.node.ssh) as host:
            return await host.run(command, timeout_s=timeout_s, check=False)

    def physical_backup_archive_settings(self) -> dict[str, str]:
        setup = self._setup()
        config = f" --config={setup.config}" if setup.config else ""
        return {"archive_mode": "on", "archive_command": f"{setup.tool}{config} --stanza={setup.stanza} archive-push %p"}

    async def physical_backup_check(self) -> dict[str, Any]:
        setup = self._setup()
        version = await self._remote(privileged(self.node.ssh, [setup.tool, "version"], user=self.node.os_user, cwd="/tmp"),
                                     COMMAND_TIMEOUT_S)
        check = await self._remote(self._tool("check"), COMMAND_TIMEOUT_S)
        return {"version": (version.stdout or "").strip()[:200] if version.exit_status == 0 else None,
                "check_exit": check.exit_status,
                "check_output": ((check.stderr or "") + (check.stdout or "")).strip()[-1000:]}

    def physical_backup_command(self, annotation: str, process_max: int, prefix: Sequence[str] = ()) -> str:
        return self._tool("--type=full", "--start-fast", f"--process-max={int(process_max)}",
                          f"--annotation={ANNOTATION_KEY}={annotation}", "backup", prefix=prefix)

    async def physical_backup_sessions(self) -> list[dict[str, Any]]:
        conn = await self._connect(timeout_s=10.0)
        try:
            return [dict(r) for r in await conn.fetch(SESSIONS_SQL)]
        finally:
            await conn.close()

    async def end_physical_backup_sessions(self) -> int:
        r = await self._remote(self._psql_as_os_user(END_SESSIONS_SQL), 30.0)
        if r.exit_status != 0:
            raise RuntimeError(f"the backup's sessions could not be ended (exit {r.exit_status}): "
                               f"{(r.stderr or r.stdout).strip()[:300]}")
        text = r.stdout.strip().splitlines()
        return int(text[-1]) if text and text[-1].strip().isdigit() else 0

    async def physical_backup_info(self, annotation: str, started_wall_s: float | None) -> dict[str, Any]:
        r = await self._remote(self._tool("--output=json", "info"), COMMAND_TIMEOUT_S)
        out: dict[str, Any] = {"info_exit": r.exit_status, "found": False}
        if r.exit_status != 0:
            out["info_error"] = (r.stderr or r.stdout or "").strip()[-500:]
            return out
        try:
            out.update(find_backup(json.loads(r.stdout), self._setup().stanza, annotation, started_wall_s))
        except (ValueError, TypeError, KeyError) as exc:
            out["info_error"] = f"the listing could not be read: {type(exc).__name__}: {exc}"[:500]
        return out

    async def physical_backup_verify(self, timeout_s: float) -> dict[str, Any]:
        started = time.monotonic()
        r = await self._remote(self._tool("verify"), timeout_s)
        return {"verify_exit": r.exit_status, "verify_errors": ((r.stderr or "") + (r.stdout or "")).strip()[-1000:],
                "verify_s": round(time.monotonic() - started, 1)}

    def _psql_at(self, socket_dir: str, port: int, sql: str) -> str:
        return self._as_os_user(["psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-h", socket_dir, "-p", str(port),
                                 "-d", self.node.db.dbname, "-c", sql])

    async def physical_restore_check(self, label: str, target_dir: str, tables: list[str], count_tables: list[str],
                                     timeout_s: float) -> dict[str, Any]:
        setup = self._setup()
        out: dict[str, Any] = {"label": label, "target_dir": target_dir, "started": False}
        deadline = time.monotonic() + timeout_s
        made = await self._remote(privileged(self.node.ssh, ["/usr/bin/mkdir", "-m", "0700", target_dir],
                                             user=self.node.os_user), COMMAND_TIMEOUT_S)
        if made.exit_status != 0:
            out.update(restore_exit=None, restore_errors=f"{target_dir} could not be created: "
                                                         f"{(made.stderr or made.stdout).strip()[:300]}")
            return out
        started = time.monotonic()
        restore = await self._remote(self._tool(f"--set={label}", f"--pg1-path={target_dir}", "--type=immediate",
                                                "--target-action=promote", "--archive-mode=off", "restore"),
                                     max(1.0, deadline - time.monotonic()))
        out.update(restore_exit=restore.exit_status, restore_errors=(restore.stderr or "").strip()[-1000:],
                   restore_s=round(time.monotonic() - started, 1))
        if restore.exit_status != 0:
            return out
        wait_s = int(max(1.0, deadline - time.monotonic()))
        options = f"-p {setup.restore_port} -c unix_socket_directories={target_dir} {RESTORE_SERVER_OPTIONS}"
        start = await self._remote(self._as_os_user(["pg_ctl", "-D", target_dir, "-l", f"{target_dir}/{RESTORE_LOG}",
                                                     "-w", "-t", str(wait_s), "-o", options, "start"]), wait_s + 30.0)
        out.update(start_exit=start.exit_status, start_s=round(time.monotonic() - started, 1) - out["restore_s"])
        if start.exit_status != 0:
            out["start_errors"] = ((start.stderr or "") + (start.stdout or "")).strip()[-1000:]
            return out
        out["started"] = True
        recovery = await self._remote(self._psql_at(target_dir, setup.restore_port, "SELECT pg_is_in_recovery()"), 60.0)
        out["in_recovery"] = None if recovery.exit_status != 0 else recovery.stdout.strip() == "t"
        listed = ",".join(f"'{t}'" for t in tables)
        missing = await self._remote(self._psql_at(
            target_dir, setup.restore_port,
            f"SELECT t FROM unnest(ARRAY[{listed}]::text[]) t WHERE to_regclass(t) IS NULL ORDER BY t"), 60.0)
        out["tables_missing"] = (missing.stdout.split() if missing.exit_status == 0 else None)
        counts: dict[str, int | None] = {}
        for table in count_tables:
            r = await self._remote(self._psql_at(target_dir, setup.restore_port, f"SELECT count(*) FROM {table}"),
                                   max(30.0, deadline - time.monotonic()))
            text = r.stdout.strip()
            counts[table] = int(text) if r.exit_status == 0 and text.isdigit() else None
        out["counts"] = counts
        return out

    async def stop_restore_server(self, target_dir: str) -> dict[str, Any]:
        status = await self._remote(self._as_os_user(["pg_ctl", "-D", target_dir, "status"]), 30.0)
        if status.exit_status != 0:            # 3: not running; 4: no data directory -- nothing to stop
            return {"was_running": False, "stopped": True}
        stop = await self._remote(self._as_os_user(["pg_ctl", "-D", target_dir, "-m", "fast", "-w", "-t",
                                                    str(STOP_TIMEOUT_S), "stop"]), STOP_TIMEOUT_S + 30.0)
        if stop.exit_status != 0:
            stop = await self._remote(self._as_os_user(["pg_ctl", "-D", target_dir, "-m", "immediate", "-w", "stop"]), 60.0)
        return {"was_running": True, "stopped": stop.exit_status == 0}

    async def table_row_counts(self, tables: list[str]) -> dict[str, int]:
        conn = await self._connect(timeout_s=10.0)
        try:
            return {t: int(await conn.fetchval(f"SELECT count(*) FROM {t}")) for t in tables}
        finally:
            await conn.close()

    async def archiver_state(self) -> dict[str, Any]:
        conn = await self._connect(timeout_s=10.0)
        try:
            row = await conn.fetchrow(ARCHIVER_SQL)
        finally:
            await conn.close()
        return {"archived_count": int(row["archived_count"]), "failed_count": int(row["failed_count"]),
                "last_failed_wal": row["last_failed_wal"]}

    async def wal_state(self) -> dict[str, Any]:
        # pg_ls_waldir() is for superusers and pg_monitor: read as the cluster's OS user
        r = await self._remote(self._psql_as_os_user(WAL_SQL), 30.0)
        fields = r.stdout.strip().split("|") if r.exit_status == 0 else []
        if len(fields) != 2 or not all(f.strip().isdigit() for f in fields):
            raise RuntimeError(f"the WAL directory's size could not be read (exit {r.exit_status}): "
                               f"{(r.stderr or r.stdout).strip()[:300]}")
        return {"wal_bytes": int(fields[0]), "max_wal_bytes": int(fields[1])}

    async def server_started_at(self) -> float:
        conn = await self._connect(timeout_s=10.0)
        try:
            return float(await conn.fetchval("SELECT extract(epoch FROM pg_postmaster_start_time())::float8"))
        finally:
            await conn.close()

    async def observe_wal_settings(self) -> dict[str, str]:
        conn = await self._connect(timeout_s=10.0)
        try:
            rows = await conn.fetch("SELECT name, current_setting(name) AS value FROM pg_settings WHERE name = ANY($1::text[])",
                                    list(WAL_SETTINGS))
        finally:
            await conn.close()
        return {r["name"]: r["value"] for r in rows}


def find_backup(info: Any, stanza: str, annotation: str, started_wall_s: float | None) -> dict[str, Any]:
    """The backup of this run in the tool's JSON listing (`info --output=json`): the one carrying the
    run's annotation; from a listing without annotations, the full backup that started at or after
    `started_wall_s`. Never the newest backup just because it is the newest."""
    entry = next((s for s in info if s.get("name") == stanza), None)
    if entry is None:
        return {"found": False, "info_error": f"stanza {stanza!r} is not in the listing"}
    backups = entry.get("backup") or []
    mine = [b for b in backups if (b.get("annotation") or {}).get(ANNOTATION_KEY) == annotation]
    how = "annotation"
    if not mine and started_wall_s is not None and not any(b.get("annotation") for b in backups):
        mine = [b for b in backups if b.get("type") == "full"
                and float((b.get("timestamp") or {}).get("start") or 0) >= started_wall_s - 5.0]
        how = "start time (the listing keeps no annotations)"
    if not mine:
        return {"found": False, "backups_listed": len(backups)}
    b = mine[-1]
    info_part = b.get("info") or {}
    return {"found": True, "matched_by": how, "label": b.get("label"), "type": b.get("type"),
            "error": bool(b.get("error", False)), "size_bytes": info_part.get("size"),
            "repo_bytes": (info_part.get("repository") or {}).get("delta"),
            "stanza_status": (entry.get("status") or {}).get("message")}
