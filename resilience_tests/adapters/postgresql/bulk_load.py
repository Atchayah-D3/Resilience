"""PostgreSQL side of NL-N-I05a, a big data import (fault type bulk_load, spec 013).

The load table is the harness's own, in a schema of its own (resilience_load.order_import): an
archive of order lines with a primary key numbered by the table (import_id) and an index on item_id,
autovacuum off on it (so no vacuum after the load is mistaken for a slow recovery). The loader login
(node.loader, the operator's) gets USAGE on the schema and INSERT on the table, nothing else. The load
itself is one COPY FROM STDIN from a process of its own (load_process.py), tagged
application_name = 'resilience-loader'. The harness never writes a server setting or the login.

Readings for the run: the WAL position and the checkpointer's counters at the COPY's start and commit
(PostgreSQL 17: pg_stat_checkpointer; before: pg_stat_bgwriter), the COPY's own progress
(pg_stat_progress_copy, visible to the harness role through pg_read_all_stats), the checkpoint lines
of the server log (log_checkpoints), the WAL directory's size and the data filesystem's space over SSH
(the harness role has no pg_monitor for pg_ls_waldir), the rows in the table.

Revert, idempotent and from a fresh process (the kill switch): stop the loader of this process (an
unfinished COPY is rolled back), end every tagged session as the cluster's OS user (another role's
sessions), drop the schema. The next run's preflight does the same.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from typing import TYPE_CHECKING, Any

import asyncpg

from resilience_tests.adapters.base import BulkLoadSupport
from resilience_tests.adapters.postgresql.leak import ROLE_SQL, parse_role_config
from resilience_tests.adapters.postgresql.load_process import (CLOSE_TIMEOUT_S, DONE_PHASES, LOADER_APPLICATION_NAME,
                                                               REPLY_TIMEOUT_S, LoaderProcess)
from resilience_tests.execution.remote import RemoteHost, privileged
from resilience_tests.execution.workload.load_file import COLUMNS

if TYPE_CHECKING:
    from resilience_tests.adapters.postgresql.host import PostgreSQLCore
else:
    PostgreSQLCore = object

LOAD_SCHEMA = "resilience_load"
LOAD_TABLE = "order_import"
LOAD_INDEX = "order_import_item_id"
QUALIFIED = f"{LOAD_SCHEMA}.{LOAD_TABLE}"
STAGING_TABLE = "order_staging"                 # 5b: the plain staging table, emptied and reloaded
TABLES = {"import": LOAD_TABLE, "staging": STAGING_TABLE}
CONNECT_TIMEOUT_S = 10.0
COUNT_TIMEOUT_S = 900.0
DROP_LOCK_TIMEOUT = "60s"
SSH_TIMEOUT_S = 30.0
SERVER_GONE_POLLS = 50
SERVER_GONE_PAUSE_S = 0.2

LOAD_SETTINGS = ("max_wal_size", "min_wal_size", "checkpoint_timeout", "checkpoint_completion_target",
                 "full_page_writes", "wal_compression", "wal_level", "log_checkpoints", "synchronous_commit",
                 "wal_buffers", "server_version")
DERIVED_SQL = ("SELECT pg_size_bytes(current_setting('max_wal_size')) AS max_wal_size_bytes, "
               "(SELECT setting::float8 * CASE unit WHEN 'ms' THEN 0.001 WHEN 's' THEN 1 WHEN 'min' THEN 60 "
               "        WHEN 'h' THEN 3600 WHEN 'd' THEN 86400 END FROM pg_settings WHERE name = 'checkpoint_timeout') "
               "AS checkpoint_timeout_s")
CHECKPOINTS_17 = ("SELECT json_build_object('timed', num_timed, 'requested', num_requested, 'write_time_ms', "
                  "write_time, 'sync_time_ms', sync_time, 'buffers_written', buffers_written)::text FROM pg_stat_checkpointer")
CHECKPOINTS_OLD = ("SELECT json_build_object('timed', checkpoints_timed, 'requested', checkpoints_req, 'write_time_ms', "
                   "checkpoint_write_time, 'sync_time_ms', checkpoint_sync_time, 'buffers_written', "
                   "buffers_checkpoint)::text FROM pg_stat_bgwriter")
LSN_SQL = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint"
PROGRESS_SQL = ("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint AS lsn, "
                "(SELECT tuples_processed FROM pg_stat_progress_copy WHERE pid = $1) AS tuples")
TAGGED_SQL = (f"SELECT count(*) FROM pg_stat_activity WHERE application_name = '{LOADER_APPLICATION_NAME}' "
              "AND backend_type = 'client backend'")
TERMINATE_SQL = (f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                 f"WHERE application_name = '{LOADER_APPLICATION_NAME}' AND pid <> pg_backend_pid()")
def qualified(kind: str) -> str:
    """The harness table of a kind: `import` (5a, 5c) or `staging` (5b)."""
    return f"{LOAD_SCHEMA}.{TABLES[kind]}"


def relations_sql(table: str) -> str:
    return (f"SELECT to_regclass('{table}') IS NOT NULL AS present, "
            f"coalesce((SELECT array_agg(i.indexrelid::regclass::text ORDER BY 1) FROM pg_index i "
            f"          WHERE i.indrelid = to_regclass('{table}')), '{{}}') AS indexes, "
            f"CASE WHEN to_regclass('{table}') IS NULL THEN NULL "
            f"     ELSE pg_total_relation_size(to_regclass('{table}')) END AS bytes")


RELATIONS_SQL = relations_sql(QUALIFIED)


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def table_ddl(loader: str) -> list[str]:
    """The statements that make the load table and let `loader` insert into it."""
    return [
        f"CREATE SCHEMA IF NOT EXISTS {LOAD_SCHEMA}",
        f"DROP TABLE IF EXISTS {QUALIFIED}",
        f"""CREATE TABLE {QUALIFIED} (
              import_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
              w_id        int NOT NULL,
              d_id        int NOT NULL,
              o_id        int NOT NULL,
              ol_number   int NOT NULL,
              item_id     int NOT NULL,
              supply_w_id int NOT NULL,
              quantity    int NOT NULL,
              amount      numeric(6,2) NOT NULL,
              delivery_d  timestamptz,
              dist_info   char(24) NOT NULL,
              note        text
            ) WITH (autovacuum_enabled = false)""",
        f"CREATE INDEX {LOAD_INDEX} ON {QUALIFIED} (item_id)",
        f"GRANT USAGE ON SCHEMA {LOAD_SCHEMA} TO {quote_ident(loader)}",
        f"GRANT INSERT ON {QUALIFIED} TO {quote_ident(loader)}",
    ]


def staging_ddl(loader: str) -> list[str]:
    """5b's plain staging table: the data file's columns, no key and no index, autovacuum off; the loader may
    insert into it and empty it (TRUNCATE needs its own privilege), nothing else."""
    table = qualified("staging")
    return [
        f"CREATE SCHEMA IF NOT EXISTS {LOAD_SCHEMA}",
        f"DROP TABLE IF EXISTS {table}",
        f"""CREATE TABLE {table} (
              w_id        int NOT NULL,
              d_id        int NOT NULL,
              o_id        int NOT NULL,
              ol_number   int NOT NULL,
              item_id     int NOT NULL,
              supply_w_id int NOT NULL,
              quantity    int NOT NULL,
              amount      numeric(6,2) NOT NULL,
              delivery_d  timestamptz,
              dist_info   char(24) NOT NULL,
              note        text
            ) WITH (autovacuum_enabled = false)""",
        f"GRANT USAGE ON SCHEMA {LOAD_SCHEMA} TO {quote_ident(loader)}",
        f"GRANT INSERT, TRUNCATE ON {table} TO {quote_ident(loader)}",
    ]


# log_checkpoints lines (PostgreSQL 15 and later name the WAL trigger "wal"; 14 and before "xlog")
_CP_START_RE = re.compile(r"\bcheckpoint starting:(?P<flags>(?: [a-z-]+)+)\s*$")
_CP_DONE_RE = re.compile(r"\bcheckpoint complete: wrote (?P<buffers>\d+) buffers.*?write=(?P<write>[\d.]+) s, "
                         r"sync=(?P<sync>[\d.]+) s, total=(?P<total>[\d.]+) s(?:.*?distance=(?P<distance>\d+) kB)?")
_CP_TOO_OFTEN_RE = re.compile(r"\bcheckpoints are occurring too frequently \((?P<apart>\d+) seconds? apart\)")


def checkpoint_log_entry(line: str) -> dict[str, Any] | None:
    m = _CP_START_RE.search(line)
    if m:
        flags = m.group("flags").split()
        return {"event": "start", "flags": ["wal" if f == "xlog" else f for f in flags]}
    m = _CP_DONE_RE.search(line)
    if m:
        return {"event": "complete", "buffers": int(m.group("buffers")), "write_s": float(m.group("write")),
                "sync_s": float(m.group("sync")), "total_s": float(m.group("total")),
                "distance_kb": int(m.group("distance")) if m.group("distance") else None}
    m = _CP_TOO_OFTEN_RE.search(line)
    if m:
        return {"event": "too_often", "apart_s": int(m.group("apart"))}
    return None


def parse_du_bytes(text: str) -> int | None:
    """`du -sb <dir>`: the first field of its last line."""
    lines = [x for x in text.strip().splitlines() if x.strip()]
    field = lines[-1].split()[0] if lines else ""
    return int(field) if field.isdigit() else None


def parse_df_bytes(text: str) -> dict[str, Any] | None:
    """`df -PB1 <data dir> <data dir>/pg_wal/`: size, used and available bytes of the data directory's
    filesystem (the first line after the header), and whether the WAL directory is on the same one."""
    lines = [x.split() for x in text.strip().splitlines()[1:] if x.strip()]
    if not lines or len(lines[0]) < 4 or not all(f.isdigit() for f in lines[0][1:4]):
        return None
    data = lines[0]
    out: dict[str, Any] = {"size_bytes": int(data[1]), "used_bytes": int(data[2]), "avail_bytes": int(data[3]),
                           "filesystem": data[0]}
    if len(lines) > 1:
        out["wal_filesystem"] = lines[1][0]
        out["wal_same_filesystem"] = lines[1][0] == data[0] and lines[1][-1] == data[-1]
    return out


class BulkLoadMixin(BulkLoadSupport, PostgreSQLCore):
    """Bulk-load methods of PostgreSQLAdapter (NL-N-I05a); uses the core's `node`, `_connect` and
    `_psql_as_os_user` (host.py)."""

    _load: dict[str, Any] | None = None
    _loader: LoaderProcess | None = None
    _load_conn: asyncpg.Connection | None = None
    _checkpoints_sql: str | None = None

    def _loader_endpoint(self) -> Any:
        return getattr(self.node, "loader", None)

    # --- reading -------------------------------------------------------------------------------

    async def observe_load_settings(self) -> dict[str, str | None]:
        login = self._loader_endpoint()
        out: dict[str, str | None] = {"loader_login": login.user if login else None}
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            for name in LOAD_SETTINGS:
                value = await conn.fetchval("SELECT current_setting($1, true)", name)
                out[name] = None if value is None else str(value)
            derived = await conn.fetchrow(DERIVED_SQL)
            row = await conn.fetchrow(ROLE_SQL, login.user) if login else None
        finally:
            await conn.close()
        out["max_wal_size_bytes"] = None if derived["max_wal_size_bytes"] is None else str(int(derived["max_wal_size_bytes"]))
        timeout = derived["checkpoint_timeout_s"]
        out["checkpoint_timeout_s"] = None if timeout is None else f"{float(timeout):g}"
        out["role_exists"] = "true" if row else "false"
        out["role_can_login"] = ("true" if row["rolcanlogin"] else "false") if row else None
        out["role_superuser"] = ("true" if row["rolsuper"] else "false") if row else None
        config = parse_role_config(list(row["config"])) if row else {}
        out["role_config"] = ";".join(f"{k}={v}" for k, v in sorted(config.items())) or None
        return out

    async def _checkpoint_counters(self, conn: asyncpg.Connection) -> dict[str, Any]:
        if self._checkpoints_sql is None:
            version = int(await conn.fetchval("SHOW server_version_num"))
            self._checkpoints_sql = CHECKPOINTS_17 if version >= 170000 else CHECKPOINTS_OLD
        return json.loads(await conn.fetchval(self._checkpoints_sql))

    async def _wal_and_checkpoints(self) -> tuple[int, dict[str, Any]]:
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            return int(await conn.fetchval(LSN_SQL)), await self._checkpoint_counters(conn)
        finally:
            await conn.close()

    def checkpoint_log_entry(self, line: str) -> dict[str, Any] | None:
        return checkpoint_log_entry(line)

    async def wal_directory_bytes(self) -> int:
        command = privileged(self.node.ssh, ["du", "-sbH", f"{self.node.pgdata}/pg_wal"], user=self.node.os_user,
                             cwd="/tmp")
        async with RemoteHost(self.node.ssh) as host:
            r = await host.run(command, timeout_s=SSH_TIMEOUT_S, check=False)
        size = parse_du_bytes(r.stdout) if r.exit_status == 0 else None
        if size is None:
            raise RuntimeError(f"du of the WAL directory failed (exit {r.exit_status}): {(r.stderr or r.stdout).strip()[:200]}")
        return size

    async def data_filesystem_space(self) -> dict[str, Any]:
        command = privileged(self.node.ssh, ["df", "-PB1", self.node.pgdata, f"{self.node.pgdata}/pg_wal/"])
        async with RemoteHost(self.node.ssh) as host:
            r = await host.run(command, timeout_s=SSH_TIMEOUT_S, check=False)
        space = parse_df_bytes(r.stdout) if r.exit_status == 0 else None
        if space is None:
            raise RuntimeError(f"df of the data directory failed (exit {r.exit_status}): {(r.stderr or r.stdout).strip()[:200]}")
        return space

    async def load_table_rows(self, kind: str = "import") -> int:
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S, command_timeout=COUNT_TIMEOUT_S)
        try:
            return int(await conn.fetchval(f"SELECT count(*) FROM {qualified(kind)}"))
        finally:
            await conn.close()

    async def load_table_relations(self, kind: str = "import") -> dict[str, Any]:
        table = qualified(kind)
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            row = await conn.fetchrow(relations_sql(table))
        finally:
            await conn.close()
        return {"table": table if row["present"] else None, "indexes": list(row["indexes"] or []),
                "bytes": None if row["bytes"] is None else int(row["bytes"])}

    async def loader_login_check(self) -> dict[str, Any]:
        login = self._loader_endpoint()
        if login is None:
            return {"ok": False, "login": None, "error": "the environment names no loader login (node.loader)"}
        started = time.monotonic()
        try:
            conn = await self._connect(endpoint=login, timeout_s=CONNECT_TIMEOUT_S,
                                       server_settings={"application_name": LOADER_APPLICATION_NAME})
        except Exception as exc:  # noqa: BLE001 -- the reason is the answer (password, pg_hba.conf, network)
            return {"ok": False, "login": login.user, "seconds": round(time.monotonic() - started, 3),
                    "error": f"{type(exc).__name__}: {exc}"[:300]}
        try:
            user = await conn.fetchval("SELECT current_user")
        finally:
            await conn.close()
        return {"ok": user == login.user, "login": login.user, "user": user,
                "seconds": round(time.monotonic() - started, 3)}

    # --- the load ------------------------------------------------------------------------------

    async def prepare_load_table(self, kind: str = "import") -> dict[str, Any]:
        login = self._loader_endpoint()
        if login is None:
            raise RuntimeError("the environment names no loader login (node.loader)")
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S, command_timeout=120.0)
        try:
            async with conn.transaction():
                for statement in (staging_ddl if kind == "staging" else table_ddl)(login.user):
                    await conn.execute(statement)
        finally:
            await conn.close()
        indexes = [] if kind == "staging" else [f"{LOAD_SCHEMA}.{LOAD_TABLE}_pkey", f"{LOAD_SCHEMA}.{LOAD_INDEX}"]
        return {"table": qualified(kind), "columns": list(COLUMNS), "indexes": indexes}

    async def start_load(self, *, file_path: str, file_rows: int, row_cap: int, passes_max: int | None,
                         batch_rows: int | None = None, mode: str = "import",
                         table: str | None = None) -> dict[str, Any]:
        login = self._loader_endpoint()
        if login is None:
            return {"supported": False, "error": "the environment names no loader login (node.loader)"}
        if self._loader is not None and not self._loader.stopped:
            return {"supported": False, "error": "a load is already running in this process"}
        kind = table or ("staging" if mode == "reload" else "import")
        lsn, checkpoints = await self._wal_and_checkpoints()
        loader = LoaderProcess(
            {"host": login.host, "port": login.port, "database": login.dbname, "user": login.user},
            {"file_path": file_path, "file_rows": file_rows, "row_cap": row_cap, "passes_max": passes_max,
             "batch_rows": batch_rows, "mode": mode, "table": TABLES[kind], "schema": LOAD_SCHEMA,
             "columns": list(COLUMNS)})
        try:
            pid, backend = await loader.start()
        except Exception as exc:  # noqa: BLE001 -- the load did not start: the driver refuses
            return {"supported": False, "error": f"{type(exc).__name__}: {exc}"[:300]}
        self._loader = loader
        self._load = {"started": True, "file": file_path, "file_rows": file_rows, "row_cap": row_cap,
                      "passes_max": passes_max, "batch_rows": batch_rows, "mode": mode, "table": qualified(kind),
                      "loader_pid": pid, "backend_pid": backend, "login": login.user,
                      "wal_lsn_start": lsn, "checkpoints_start": checkpoints, "wal_lsn_end": None,
                      "checkpoints_end": None, "finish": None}
        first = await loader.begin()
        if first.get("phase") in DONE_PHASES and not first.get("rows_sent"):
            await loader.stop("the COPY did not start")
            self._load["final"] = first
            return {"supported": False, "error": first.get("error") or "the COPY ended before any row was sent"}
        self._load["started_mono_ns"] = first.get("started_mono_ns")
        return {"supported": True, "t0_mono_ns": first.get("started_mono_ns") or time.monotonic_ns(),
                "loader_pid": pid, "backend_pid": backend, "login": login.user,
                "application_name": LOADER_APPLICATION_NAME, "table": qualified(kind), "mode": mode, "row_cap": row_cap,
                "file_rows": file_rows, "passes_max": passes_max, "batch_rows": batch_rows, "wal_lsn_start": lsn,
                "checkpoints_start": checkpoints}

    async def load_progress(self) -> dict[str, Any]:
        load, loader = self._load, self._loader
        if load is None or loader is None:
            raise RuntimeError("no load was started in this process")
        state = await loader.state()
        conn = self._load_conn
        if conn is None or conn.is_closed():
            conn = self._load_conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S, server_settings={
                "application_name": "resilience-load-progress"})
        try:
            row = await conn.fetchrow(PROGRESS_SQL, load["backend_pid"], timeout=5.0)
        except Exception:
            await self._close_load_conn()
            raise
        return {"t_mono_ns": time.monotonic_ns(), "wal_bytes": int(row["lsn"]) - int(load["wal_lsn_start"]),
                "rows_sent": state.get("rows_sent"), "passes": state.get("passes"), "phase": state.get("phase"),
                "ended_by": state.get("ended_by"),
                "tuples_processed": None if row["tuples"] is None else int(row["tuples"])}

    async def _close_load_conn(self) -> None:
        conn, self._load_conn = self._load_conn, None
        if conn is not None and not conn.is_closed():
            try:
                await asyncio.wait_for(conn.close(), 5.0)
            except Exception:  # noqa: BLE001
                conn.terminate()

    async def finish_load(self, *, ended_by: str, timeout_s: float) -> dict[str, Any]:
        load, loader = self._load, self._loader
        if load is None or loader is None:
            return {"committed": False, "error": "no load was started in this process"}
        if load.get("finish") is not None:
            return dict(load["finish"])
        error = None
        try:
            state = await loader.finish(ended_by, timeout_s) if not loader.stopped else (loader.final or {})
            if load.get("mode") == "reload" and state.get("phase") not in DONE_PHASES and not loader.stopped:
                # 5b: the round in progress did not commit within the finish cap: cancelled (rolled back),
                # so the staging table keeps the previous round
                state = await loader.request("abort", "cancelled at the round finish cap",
                                             timeout_s=REPLY_TIMEOUT_S + CLOSE_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001 -- recorded; the rows check then fails
            state, error = (loader.final or {}), f"{type(exc).__name__}: {exc}"[:300]
        try:
            lsn, checkpoints = await self._wal_and_checkpoints()
        except Exception as exc:  # noqa: BLE001 -- the server may have crashed: recorded, the rules then fail
            lsn, checkpoints = None, None
            error = error or f"the WAL position and checkpoint counters could not be read at the end: {type(exc).__name__}: {exc}"[:300]
        load.update(wal_lsn_end=lsn, checkpoints_end=checkpoints)
        result = {"committed": state.get("phase") == "committed", "rows_copied": state.get("rows_copied"),
                  "rows_sent": state.get("rows_sent"), "committed_mono_ns": state.get("committed_mono_ns"),
                  "ended_by": state.get("ended_by") or ended_by, "phase": state.get("phase"),
                  "error": error or state.get("error"), "wal_lsn_end": lsn, "checkpoints_end": checkpoints}
        load["finish"], load["final"] = result, state
        await loader.stop("finished")
        await self._close_load_conn()
        return dict(result)

    async def load_state(self) -> dict[str, Any]:
        load, loader = self._load, self._loader
        if load is None:
            return {"started": False}
        state = load.get("final") if loader is None or loader.stopped else None
        if state is None and loader is not None:
            try:
                state = await loader.state()
            except Exception as exc:  # noqa: BLE001 -- what was recorded still stands
                state = {"error": f"{type(exc).__name__}: {exc}"[:300]}
        state = state or {}
        finish = load.get("finish") or {}
        return {**{k: v for k, v in load.items() if k not in ("final", "finish")},
                "phase": state.get("phase"), "ended_by": finish.get("ended_by") or state.get("ended_by"),
                "rows_sent": state.get("rows_sent"), "rows_copied": state.get("rows_copied"),
                "passes": state.get("passes"), "bytes_sent": state.get("bytes_sent"),
                "committed_mono_ns": state.get("committed_mono_ns"), "error": finish.get("error") or state.get("error"),
                "load": list(state.get("load") or []), "cpu_pct_mean": state.get("cpu_pct_mean"),
                "cpu_pct_max": state.get("cpu_pct_max"), "loop_lag_max_s": state.get("loop_lag_max_s"),
                "commits": state.get("commits"), "rounds": [dict(r) for r in state.get("rounds") or []]}

    # --- revert --------------------------------------------------------------------------------

    async def _tagged(self) -> int:
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            return int(await conn.fetchval(TAGGED_SQL))
        finally:
            await conn.close()

    async def revert_load(self) -> dict[str, Any]:
        detail: dict[str, Any] = {}
        loader = self._loader
        if loader is not None and not loader.stopped:
            final = await loader.stop("reverted by the harness")
            if self._load is not None and final is not None:
                self._load.setdefault("final", final)
            detail["loader_stopped"] = True
        await self._close_load_conn()
        remaining = await self._tagged()
        detail["terminated_on_server"] = 0
        if remaining:
            # another role's sessions: ended as the cluster's OS user (a superuser on the local socket)
            try:
                async with RemoteHost(self.node.ssh) as host:
                    r = await host.run(self._psql_as_os_user(TERMINATE_SQL), timeout_s=SSH_TIMEOUT_S, check=False)
                detail["terminated_on_server"] = int(r.stdout.strip() or 0) if r.exit_status == 0 else 0
                if r.exit_status != 0:
                    detail["terminate_error"] = (r.stderr or r.stdout).strip()[:300]
            except Exception as exc:  # noqa: BLE001 -- recorded; what is left is read back below
                detail["terminate_error"] = f"{type(exc).__name__}: {exc}"
            for _ in range(SERVER_GONE_POLLS):
                remaining = await self._tagged()
                if not remaining:
                    break
                await asyncio.sleep(SERVER_GONE_PAUSE_S)
        detail["sessions_remaining"] = remaining
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S, command_timeout=300.0)
        try:
            await conn.execute(f"SET lock_timeout = '{DROP_LOCK_TIMEOUT}'")
            await conn.execute(f"DROP SCHEMA IF EXISTS {LOAD_SCHEMA} CASCADE")
            detail["schema_dropped"] = True
        finally:
            await conn.close()
        if remaining:
            raise RuntimeError(f"{remaining} loader session(s) ({LOADER_APPLICATION_NAME}) still open after the revert"
                               f"{'; ' + detail['terminate_error'] if detail.get('terminate_error') else ''}")
        return detail

    async def load_leftovers(self) -> dict[str, Any]:
        left = [kind for kind in TABLES if (await self.load_table_relations(kind))["table"] is not None]
        return {"sessions": await self._tagged(), "table": bool(left), "tables": [qualified(k) for k in left]}

    # --- the pilot -----------------------------------------------------------------------------

    async def load_pilot(self, *, file_path: str, file_rows: int, seconds: float,
                         kind: str = "import") -> dict[str, Any]:
        await self.revert_load()
        await self.prepare_load_table(kind)
        try:
            started = await self.start_load(file_path=file_path, file_rows=file_rows, row_cap=10 ** 12,
                                            passes_max=None, table=kind)
            if not started.get("supported"):
                raise RuntimeError(f"the pilot's load did not start: {started.get('error')}")
            t0 = int(started["t0_mono_ns"])
            while (time.monotonic_ns() - t0) / 1e9 < seconds:
                progress = await self.load_progress()
                if progress.get("phase") in DONE_PHASES:
                    break
                await asyncio.sleep(1.0)
            done = await self.finish_load(ended_by="pilot", timeout_s=300.0)
            if not done.get("committed"):
                raise RuntimeError(f"the pilot's COPY did not commit: {done.get('error')}")
            rows = int(done["rows_copied"] or 0)
            spent = (int(done["committed_mono_ns"]) - t0) / 1e9
            relations = await self.load_table_relations(kind)
            state = await self.load_state()
            wal = int(done["wal_lsn_end"]) - int(started["wal_lsn_start"])
            conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
            try:
                version = await conn.fetchval("SELECT current_setting('server_version')")
            finally:
                await conn.close()
            return {"seconds": round(spent, 3), "rows": rows, "rows_per_s": round(rows / spent, 1) if spent else None,
                    "wal_bytes": wal, "wal_bytes_per_row": round(wal / rows, 2) if rows else None,
                    "wal_mb_s": round(wal / spent / 1e6, 2) if spent else None,
                    "disk_bytes_per_row": round(relations["bytes"] / rows, 2) if rows and relations["bytes"] else None,
                    "loader_cpu_pct_mean": state.get("cpu_pct_mean"), "loader_cpu_pct_max": state.get("cpu_pct_max"),
                    "checkpoints_requested": int((done["checkpoints_end"] or {}).get("requested") or 0)
                    - int((started["checkpoints_start"] or {}).get("requested") or 0),
                    "server_version": version, "table": kind}
        finally:
            await self.revert_load()
