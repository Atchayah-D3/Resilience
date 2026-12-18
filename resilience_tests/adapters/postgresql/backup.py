"""PostgreSQL side of NL-N-I06b, a full logical backup at peak (fault type logical_backup).

The dump is `pg_dump` in directory format with parallel jobs, run on the target as the cluster's
OS user over the local socket (the lab's `local ... trust`; no password is stored anywhere), like
pg_amcheck. Every one of its connections -- the leader and each job -- carries
application_name = 'resilience-backup' through the connection string, so the run sees them, and
cleanup and the kill switch end exactly them. They are the cluster's superuser's sessions, so they
are ended as that user too (the harness role may not signal a superuser's backend).

The tools' names depend on the distribution: PostgreSQL ships pg_dump / pg_restore, ShaktiDB the same
programs as sdb_dump / sdb_restore (same options). They are found in the node's pg_bin once per run
(resolve_backup_tools) and never guessed: none there, and the scenario refuses at init.

Reading the dump back: `pg_restore -l` lists the table of contents, and `pg_restore -f /dev/null`
reads every entry -- the table data included -- without restoring anywhere, so a dump that only
has a table of contents, or a truncated data file, is not counted as valid.
"""

from __future__ import annotations

import re
import time
from typing import TYPE_CHECKING, Any

from resilience_tests.adapters.base import BackupSupport
from resilience_tests.execution.remote import RemoteHost, privileged

if TYPE_CHECKING:
    from resilience_tests.adapters.postgresql.host import PostgreSQLCore
else:
    PostgreSQLCore = object

BACKUP_APPLICATION_NAME = "resilience-backup"
SESSIONS_SQL = ("SELECT pid, state, backend_type FROM pg_stat_activity "
                f"WHERE application_name = '{BACKUP_APPLICATION_NAME}' AND pid <> pg_backend_pid() ORDER BY pid")
END_SESSIONS_SQL = ("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                    f"WHERE application_name = '{BACKUP_APPLICATION_NAME}' AND pid <> pg_backend_pid()")
END_TIMEOUT_S = 30.0
SIZE_TIMEOUT_S = 300.0           # the dump's size and its listing
# (dump, restore) program pairs, in the order they are looked for in pg_bin
BACKUP_TOOL_PAIRS = (("pg_dump", "pg_restore"), ("sdb_dump", "sdb_restore"))
# a table-data line of `pg_restore -l`: "<id>; <oid> <oid> TABLE DATA <schema> <table> <owner>"
QUALIFIED_RE = re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*")
TABLE_DATA_RE = re.compile(r"^\d+;\s+\d+\s+\d+\s+TABLE DATA\s+(\S+)\s+(\S+)\s", re.MULTILINE)


class BackupMixin(BackupSupport, PostgreSQLCore):
    _backup_tools: tuple[str, str] | None = None

    async def resolve_backup_tools(self) -> tuple[str, str]:
        if self._backup_tools is None:
            async with RemoteHost(self.node.ssh) as host:
                r = await host.run(f"ls -1 {self.node.pg_bin}", timeout_s=SIZE_TIMEOUT_S, check=False)
            present = set(r.stdout.split()) if r.exit_status == 0 else set()
            pair = next((p for p in BACKUP_TOOL_PAIRS if set(p) <= present), None)
            if pair is None:
                raise RuntimeError(f"no dump and restore programs in {self.node.pg_bin} (looked for "
                                   f"{', '.join('/'.join(p) for p in BACKUP_TOOL_PAIRS)})")
            self._backup_tools = pair
        return self._backup_tools

    def backup_dump_command(self, dump_dir: str, jobs: int) -> str:
        if self._backup_tools is None:
            raise RuntimeError("the dump program is not known yet (resolve_backup_tools first)")
        db = self.node.db
        conninfo = f"port={db.port} dbname={db.dbname} application_name={BACKUP_APPLICATION_NAME}"
        return self._as_os_user([self._backup_tools[0], "-d", conninfo, "--format=directory", f"--jobs={int(jobs)}",
                                 f"--file={dump_dir}"])

    async def backup_read_back(self, dump_dir: str, timeout_s: float) -> dict[str, Any]:
        restore = (await self.resolve_backup_tools())[1]
        node = self.node
        out: dict[str, Any] = {"bytes": None}
        async with RemoteHost(node.ssh) as host:
            du = await host.run(privileged(node.ssh, ["/usr/bin/du", "-sb", dump_dir], user=node.os_user),
                                timeout_s=SIZE_TIMEOUT_S, check=False)
            words = du.stdout.split()
            if du.exit_status == 0 and words and words[0].isdigit():
                out["bytes"] = int(words[0])
            listing = await host.run(self._as_os_user([restore, "--list", dump_dir]),
                                     timeout_s=SIZE_TIMEOUT_S, check=False)
            out["listing_exit"] = listing.exit_status
            out["tables_with_data"] = sorted(tables_in_listing(listing.stdout)) if listing.exit_status == 0 else []
            started = time.monotonic()
            read = await host.run(self._as_os_user([restore, "--file=/dev/null", dump_dir]),
                                  timeout_s=timeout_s, check=False)
        out.update(read_back_exit=read.exit_status, read_back_errors=(read.stderr or "")[-1000:],
                   read_back_s=round(time.monotonic() - started, 1))
        return out

    async def backup_sessions(self) -> list[dict[str, Any]]:
        conn = await self._connect(timeout_s=10.0)
        try:
            return [dict(r) for r in await conn.fetch(SESSIONS_SQL)]
        finally:
            await conn.close()

    async def vacuum_tables(self, tables: list[str], timeout_s: float) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        conn = await self._connect(timeout_s=10.0)
        try:
            for table in tables:
                if not QUALIFIED_RE.fullmatch(table):
                    out.append({"table": table, "ok": False, "seconds": 0.0, "error": "not a schema-qualified name"})
                    continue
                schema, name = table.split(".")
                started = time.monotonic()
                try:   # VACUUM cannot run in a transaction block: asyncpg's execute runs it on its own
                    await conn.execute(f'VACUUM "{schema}"."{name}"', timeout=timeout_s)
                    out.append({"table": table, "ok": True, "seconds": round(time.monotonic() - started, 3), "error": None})
                except Exception as exc:  # noqa: BLE001 -- reported per table, never assumed done
                    out.append({"table": table, "ok": False, "seconds": round(time.monotonic() - started, 3),
                                "error": f"{type(exc).__name__}: {exc}"[:300]})
                    if conn.is_closed():
                        conn = await self._connect(timeout_s=10.0)
        finally:
            await conn.close()
        return out

    async def end_backup_sessions(self) -> int:
        async with RemoteHost(self.node.ssh) as host:
            r = await host.run(self._psql_as_os_user(END_SESSIONS_SQL), timeout_s=END_TIMEOUT_S, check=False)
        if r.exit_status != 0:
            raise RuntimeError(f"the backup's sessions could not be ended (exit {r.exit_status}): "
                               f"{(r.stderr or r.stdout).strip()[:300]}")
        text = r.stdout.strip().splitlines()
        return int(text[-1]) if text and text[-1].strip().isdigit() else 0

    async def database_bytes(self) -> int:
        conn = await self._connect(timeout_s=10.0)
        try:
            return int(await conn.fetchval("SELECT pg_database_size(current_database())"))
        finally:
            await conn.close()


def tables_in_listing(listing: str) -> set[str]:
    """The schema-qualified tables whose DATA a `pg_restore --list` listing holds."""
    return {f"{schema}.{table}" for schema, table in TABLE_DATA_RE.findall(listing)}
