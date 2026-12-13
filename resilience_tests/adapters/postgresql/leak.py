"""PostgreSQL side of NL-N-I02, a leaking application module (fault type connection_leak).

The leak logs in as one of the environment's leak logins -- node.leak, or node.idle_leak for the idle
leak (2a), which also carries the operator's idle_session_timeout -- a role the operator created with a
CONNECTION LIMIT; every one of its connections carries application_name = 'resilience-leak', so
cleanup and the kill switch end exactly them. The harness never writes the role or a setting.

  idle               one new connection every step, left idle; past the role's limit every login is
                     refused, and each refusal is recorded with its SQLSTATE, message and time. Every
                     connection that opened is kept as a leaked record (pid, when it went idle, when
                     it was gone and who ended it), so the run can tell whether the database ended
                     it (idle_session_timeout) and when; leak_relogin then shows the slots came back
  open_transactions  each session starts a transaction, updates its own share of one warehouse's
                     district rows (d_ytd + 1) and sends nothing more: the rows stay locked until
                     the database ends the session (idle_in_transaction_session_timeout) or the
                     harness does; either way the update is rolled back, and the transaction ids
                     are kept so the run can prove it from pg_xact_status
  storm              the limit filled (here), then login attempts at the rate the run sets, never
                     more in flight than the cap (a login being refused still holds a slot while its
                     password is checked, so the storm must not take the last free ones). The
                     attempts are made by storm processes of their own (leak_storm.py), one per share
                     of the cap the run gives (storm_caps) and each with its share of the rate, so the
                     harness's main event loop -- log reader, samplers, probe -- neither slows the storm
                     nor is slowed by it; each records its own CPU and loop delay per level, and their
                     counts are added up (merge_states).

A refusal is classified here, where the engine's messages are known: SQLSTATE 53300 is used both
for the role's limit ("too many connections for role") and for a full server ("sorry, too many
clients already"; "remaining connection slots are reserved ..."), so the message decides.

The harness role may not end another role's sessions, so the server-side backstop runs as the
cluster's OS user, as for the report sessions (analytics.py).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import platform
import ssl
import time
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

import asyncpg

from resilience_tests.adapters.base import ConnectionLeakSupport
from resilience_tests.adapters.postgresql.leak_storm import (CONNECT_TIMEOUT_S, LEAK_APPLICATION_NAME, StormProcess,
                                                             classify_login, merge_states, pilot_step, refusal_kind,
                                                             storm_login)
from resilience_tests.execution.remote import RemoteHost
from resilience_tests.execution.workload.contract import TPCC_SCHEMA

if TYPE_CHECKING:
    from resilience_tests.adapters.postgresql.host import PostgreSQLCore
else:
    PostgreSQLCore = object

PROBE_APPLICATION_NAME = "resilience-leak-probe"
SAMPLER_APPLICATION_NAME = "resilience-leak-sampler"
DISTRICT_TABLE = f"{TPCC_SCHEMA}.district"

IDLE_SESSION_TIMEOUT_TEXT = r"terminating connection due to idle-session timeout"     # 57P05

STATEMENT_TIMEOUT_S = 10.0       # the leaked UPDATE waits at most this long for a clerk's row lock
STOP_TIMEOUT_S = 10.0
SERVER_GONE_POLLS = 50
SERVER_GONE_PAUSE_S = 0.2

SERVER_SETTINGS = ("max_connections", "superuser_reserved_connections", "reserved_connections",
                   "idle_in_transaction_session_timeout", "idle_session_timeout", "log_lock_waits",
                   "deadlock_timeout", "server_version", "password_encryption")
ROLE_SETTINGS = ("idle_in_transaction_session_timeout", "idle_session_timeout", "statement_timeout", "lock_timeout")
ROLE_SQL = ("SELECT r.rolcanlogin, r.rolconnlimit, r.rolsuper, "
            "coalesce((SELECT array_agg(c ORDER BY s.setdatabase) FROM pg_db_role_setting s, unnest(s.setconfig) c "
            "WHERE s.setrole = r.oid AND s.setdatabase IN (0, (SELECT oid FROM pg_database "
            "WHERE datname = current_database()))), '{}') AS config "
            "FROM pg_roles r WHERE r.rolname = $1")
RIGHTS_SQL = ("SELECT CASE WHEN to_regnamespace($2) IS NULL THEN NULL "
              "            ELSE has_schema_privilege($1, to_regnamespace($2)::oid, 'USAGE') END AS usage, "
              "       has_table_privilege($1, to_regclass($3)::oid, 'SELECT') AS can_select, "
              "       has_table_privilege($1, to_regclass($3)::oid, 'UPDATE') AS can_update")
SLOTS_SQL = ("SELECT (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend') AS client_backends, "
             "current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int "
             "- coalesce(current_setting('reserved_connections', true)::int, 0) AS usable")
# 'blocked': sessions waiting directly on a leaked session. 'waiting': those plus every session queued
# behind them -- on a locked row only the first waiter waits on the leak's transaction, the others wait
# on that waiter's tuple lock, so 'blocked' alone shows a few where many wait (2b, 7 Dec 2026: 4 of 16).
# pg_blocking_pids is read once per waiting session (it briefly locks the lock manager).
SAMPLE_SQL = """
WITH RECURSIVE leak_pids AS MATERIALIZED (
  SELECT pid FROM pg_stat_activity WHERE application_name = $1),
waits AS MATERIALIZED (
  SELECT w.pid, b.blocker FROM pg_stat_activity w, unnest(pg_blocking_pids(w.pid)) AS b(blocker)
   WHERE w.wait_event_type = 'Lock' AND w.backend_type = 'client backend'),
chain(pid) AS (
  SELECT pid FROM waits WHERE blocker IN (SELECT pid FROM leak_pids)
  UNION
  SELECT waits.pid FROM waits JOIN chain ON waits.blocker = chain.pid)
SELECT json_build_object(
  'client_backends', (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'),
  'usable', current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int
            - coalesce(current_setting('reserved_connections', true)::int, 0),
  'leak', (SELECT coalesce(json_agg(json_build_object(
              'pid', a.pid, 'role', a.usename, 'state', a.state, 'xid', a.backend_xid IS NOT NULL,
              'rows', EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND l.granted
                              AND l.mode = 'RowExclusiveLock' AND l.relation = to_regclass($2)))
           ORDER BY a.pid), '[]'::json)
             FROM pg_stat_activity a WHERE a.application_name = $1 AND a.backend_type = 'client backend'),
  'blocked', (SELECT count(DISTINCT pid) FROM waits WHERE blocker IN (SELECT pid FROM leak_pids)),
  'waiting', (SELECT count(*) FROM chain))
"""
LEAK_UPDATE_SQL = f"UPDATE {DISTRICT_TABLE} SET d_ytd = d_ytd + 1 WHERE d_w_id = $1 AND d_id = ANY($2::int[])"
XACT_STATUS_SQL = "SELECT x, pg_xact_status(x::xid8) AS status FROM unnest($1::text[]) AS x"
TAGGED_SQL = (f"SELECT count(*) FROM pg_stat_activity WHERE application_name = '{LEAK_APPLICATION_NAME}' "
              "AND backend_type = 'client backend'")
TERMINATE_SQL = (f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                 f"WHERE application_name = '{LEAK_APPLICATION_NAME}' AND pid <> pg_backend_pid()")


def districts_of(session: int, sessions: int, districts: int = 10) -> list[int]:
    """The districts session `session` (1-based) of `sessions` locks: its own equal share, so every
    session holds rows at the same time and none waits behind another."""
    per = districts // sessions
    return list(range((session - 1) * per + 1, session * per + 1))


async def start_all(procs: Sequence[StormProcess]) -> list[int]:
    """Start every storm process; every start has finished (ready, or killed) before one that failed is
    raised, so stopping them afterwards never meets one still starting."""
    started = await asyncio.gather(*(p.start() for p in procs), return_exceptions=True)
    pids = []
    for r in started:
        if isinstance(r, BaseException):
            raise r
        pids.append(int(r))
    return pids


def parse_role_config(config: Sequence[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for entry in config:
        name, _, value = entry.partition("=")
        out[name.strip()] = value.strip()
    return out


class LeakMixin(ConnectionLeakSupport, PostgreSQLCore):
    """Connection-leak methods of PostgreSQLAdapter (NL-N-I02); uses the core's `node`, `_connect`
    and `_psql_as_os_user` (host.py)."""

    _leak: dict[str, Any] | None = None
    _leak_conns: tuple[asyncpg.Connection, ...] = ()       # replaced, never appended to in place
    _leak_tasks: tuple[asyncio.Task[None], ...] = ()
    _leak_stop: asyncio.Event | None = None
    _leak_sample_conn: asyncpg.Connection | None = None
    _storm_procs: tuple[StormProcess, ...] = ()

    def _leak_endpoint(self, login: str = "leak") -> Any:
        """The environment's leak login by name: `leak` (node.leak) or `idle_leak` (node.idle_leak)."""
        return {"leak": self.node.leak, "idle_leak": getattr(self.node, "idle_leak", None)}.get(login)

    def idle_session_timeout_log_patterns(self) -> tuple[str, ...]:
        return (IDLE_SESSION_TIMEOUT_TEXT,)

    def leak_client_versions(self) -> dict[str, str]:
        """What a storm login costs the harness depends on these: the Python, the database driver and
        the TLS/crypto library doing the client side of the password check."""
        return {"python": platform.python_version(), "driver": f"asyncpg {asyncpg.__version__}",
                "openssl": ssl.OPENSSL_VERSION}

    # --- reading -------------------------------------------------------------------------------

    async def observe_leak_settings(self, login: str = "leak") -> dict[str, str | None]:
        login = self._leak_endpoint(login)
        out: dict[str, str | None] = {"leak_login": login.user if login else None, "probe_login": self.node.db.user}
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            for name in SERVER_SETTINGS:
                value = await conn.fetchval("SELECT current_setting($1, true)", name)
                out[name] = None if value is None else str(value)
            row = await conn.fetchrow(ROLE_SQL, login.user) if login else None
            probe = await conn.fetchrow("SELECT rolsuper FROM pg_roles WHERE rolname = $1", self.node.db.user)
            rights = await conn.fetchrow(RIGHTS_SQL, login.user, TPCC_SCHEMA, DISTRICT_TABLE) if row else None
        finally:
            await conn.close()
        out["role_exists"] = "true" if row else "false"
        out["role_can_login"] = ("true" if row["rolcanlogin"] else "false") if row else None
        out["role_superuser"] = ("true" if row["rolsuper"] else "false") if row else None
        out["role_connection_limit"] = str(row["rolconnlimit"]) if row else None
        config = parse_role_config(list(row["config"])) if row else {}
        for name in ROLE_SETTINGS:
            out[f"role_{name}"] = config.get(name)
        out["probe_superuser"] = ("true" if probe["rolsuper"] else "false") if probe else None
        for key, col in (("district_usage", "usage"), ("district_select", "can_select"), ("district_update", "can_update")):
            value = rights[col] if rights else None
            out[key] = None if value is None else ("true" if value else "false")
        out["cpu_cores"] = await self._leak_cpu_cores()
        return out

    async def _leak_cpu_cores(self) -> str | None:
        try:
            async with RemoteHost(self.node.ssh) as host:
                r = await host.run("nproc", timeout_s=15.0, check=False)
        except Exception:  # noqa: BLE001 -- unreadable is None (the CPU cost is then not measured)
            return None
        value = r.stdout.strip()
        return value if r.exit_status == 0 and value.isdigit() else None

    async def leak_slots(self) -> dict[str, int]:
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            row = await conn.fetchrow(SLOTS_SQL)
        finally:
            await conn.close()
        return {"client_backends": int(row["client_backends"]), "usable": int(row["usable"])}

    async def leak_sample(self) -> dict[str, Any]:
        conn = self._leak_sample_conn
        if conn is None or conn.is_closed():
            conn = self._leak_sample_conn = await self._connect(timeout_s=5.0, server_settings={
                "application_name": SAMPLER_APPLICATION_NAME})
        asked = time.monotonic_ns()       # a connection that opened after this cannot be in the sample
        try:
            sample = json.loads(await conn.fetchval(SAMPLE_SQL, LEAK_APPLICATION_NAME, DISTRICT_TABLE, timeout=5.0))
        except Exception:
            await self._close_leak_sampler()
            raise
        sample["free"] = int(sample["usable"]) - int(sample["client_backends"])
        sample["leak_sessions"] = len(sample["leak"])
        sample["t_mono_ns"] = now = time.monotonic_ns()
        leak = self._leak
        if leak is not None and not leak["stopped"]:
            present = {int(s["pid"]) for s in sample["leak"]}
            for rec in leak["leaked"]:
                if (rec.get("gone_mono_ns") is None and not rec.get("closing") and rec["pid"] not in present
                        and int(rec.get("idle_mono_ns") or 0) < asked):
                    rec["gone_mono_ns"] = now                   # gone before the harness closed it
                    rec["ended_by"] = "server"
            leak["samples"].append(dict(sample))
        return sample

    async def _close_leak_sampler(self) -> None:
        conn, self._leak_sample_conn = self._leak_sample_conn, None
        if conn is not None and not conn.is_closed():
            try:
                await asyncio.wait_for(conn.close(), 5.0)
            except Exception:  # noqa: BLE001
                conn.terminate()

    async def probe_connect(self) -> dict[str, Any]:
        t = time.monotonic()
        try:
            conn = await self._connect(endpoint=self.node.db, timeout_s=CONNECT_TIMEOUT_S,
                                       server_settings={"application_name": PROBE_APPLICATION_NAME})
        except asyncpg.PostgresError as exc:
            return {"ok": False, "connect_s": round(time.monotonic() - t, 6), "sqlstate": exc.sqlstate,
                    "error": str(exc)[:200], "refusal": refusal_kind(exc.sqlstate, str(exc))}
        except Exception as exc:  # noqa: BLE001 -- a hang or a broken network: not connected
            return {"ok": False, "connect_s": round(time.monotonic() - t, 6), "sqlstate": None,
                    "error": f"{type(exc).__name__}: {exc}"[:200], "refusal": "other"}
        connect_s = round(time.monotonic() - t, 6)   # to the microsecond: ~10 ms logins, judged as a ratio
        try:
            await conn.fetchval("SELECT 1", timeout=5.0)
        finally:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(conn.close(), 5.0)
        return {"ok": True, "connect_s": connect_s}

    async def leaked_xact_status(self, xids: Sequence[str]) -> dict[str, str | None]:
        if not xids:
            return {}
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            rows = await conn.fetch(XACT_STATUS_SQL, list(xids))
        finally:
            await conn.close()
        return {str(r["x"]): (None if r["status"] is None else str(r["status"])) for r in rows}

    # --- the leak --------------------------------------------------------------------------------

    async def _attempt(self, endpoint: Any = None) -> tuple[dict[str, Any], asyncpg.Connection | None]:
        """One login as the leak login (the running leak's, else node.leak): opened, refused (with what
        refused it) or an error."""
        login = endpoint or (self._leak or {}).get("endpoint") or self.node.leak
        assert login is not None
        return await classify_login(lambda: self._connect(
            endpoint=login, timeout_s=CONNECT_TIMEOUT_S, command_timeout=None,
            server_settings={"application_name": LEAK_APPLICATION_NAME}))

    def _keep(self, conn: asyncpg.Connection) -> None:
        self._leak_conns = (*self._leak_conns, conn)

    async def start_leak(self, *, mode: str, limit: int, step_s: float, extra_attempts: int, sessions: int,
                         warehouse: int | None, in_flight_cap: int, login: str = "leak",
                         storm_caps: Sequence[int] | None = None) -> dict[str, Any]:
        name, login = login, self._leak_endpoint(login)
        if login is None:
            return {"supported": False, "error": f"the environment names no leak login {name!r} (node.{name})"}
        if mode not in ("idle", "open_transactions", "storm"):
            return {"supported": False, "error": f"unknown connection_leak mode {mode!r}"}
        if mode == "open_transactions" and warehouse is None:
            return {"supported": False, "error": "open transactions need a warehouse"}
        await self.stop_leak()            # a leak of an earlier start of this adapter is never left behind
        self._leak = {"mode": mode, "limit": limit, "endpoint": login, "login": name, "relogin": None,
                      "started_mono_ns": time.monotonic_ns(), "stopped": False,
                      "stopped_mono_ns": None, "attempts": [], "opened": 0, "leaked": [], "samples": [],
                      "warehouse": warehouse, "storm": {"cap": max(1, in_flight_cap), "caps": [], "levels": [],
                                                         "attempts": [], "load": [], "pids": []}}
        self._leak_stop = asyncio.Event()
        detail: dict[str, Any] = {"supported": True, "mode": mode, "login": login.user, "limit": limit,
                                  "application_name": LEAK_APPLICATION_NAME}
        if mode == "open_transactions":
            try:
                detail["leaked"] = await self._open_transactions(sessions, int(warehouse or 0))
            except Exception as exc:  # noqa: BLE001 -- reported; the fault then did not land
                await self.stop_leak()
                return {"supported": False, "error": f"leaked transactions not opened as {login.user}: "
                                                     f"{type(exc).__name__}: {exc}"[:400]}
            detail["warehouse"] = warehouse
        elif mode == "idle":
            self._leak_tasks = (asyncio.create_task(self._fill(limit + extra_attempts, step_s, record=True),
                                                    name="leak-idle"),)
        else:
            caps = [max(1, int(c)) for c in (storm_caps or [self._leak["storm"]["cap"]])]
            if sum(caps) > self._leak["storm"]["cap"]:
                await self.stop_leak()
                return {"supported": False, "error": f"the storm processes' shares {caps} of attempts in flight add up "
                                                     f"to more than the cap {self._leak['storm']['cap']}"}
            try:
                detail["storm_pids"] = await self._start_storm(login, caps)
            except Exception as exc:  # noqa: BLE001 -- reported; the fault then did not land
                await self.stop_leak()
                return {"supported": False, "error": f"the storm processes did not start: {type(exc).__name__}: {exc}"[:400]}
            self._leak["storm"].update(pids=list(detail["storm_pids"]), caps=caps)
            self._leak_tasks = (asyncio.create_task(self._fill(limit, step_s), name="leak-fill"),)
            detail.update(in_flight_cap=self._leak["storm"]["cap"], storm_caps=caps)
        detail["t0_mono_ns"] = time.monotonic_ns()
        return detail

    async def _open_transactions(self, sessions: int, warehouse: int) -> list[dict[str, Any]]:
        leak = self._leak
        assert leak is not None and leak["endpoint"] is not None
        for i in range(1, sessions + 1):
            districts = districts_of(i, sessions)
            conn = await self._connect(endpoint=leak["endpoint"], timeout_s=CONNECT_TIMEOUT_S, command_timeout=None,
                                       server_settings={"application_name": LEAK_APPLICATION_NAME})
            self._keep(conn)
            await conn.execute("BEGIN")
            await conn.execute(LEAK_UPDATE_SQL, warehouse, districts, timeout=STATEMENT_TIMEOUT_S)
            xid = str(await conn.fetchval("SELECT pg_current_xact_id()::text", timeout=STATEMENT_TIMEOUT_S))
            rec = {"session": i, "pid": int(conn.get_server_pid()), "districts": districts, "xid": xid,
                   "idle_mono_ns": time.monotonic_ns(), "gone_mono_ns": None, "ended_by": None}
            leak["leaked"].append(rec)
            conn.add_termination_listener(lambda c, rec=rec: self._leaked_gone(rec))
            leak["opened"] += 1
        return [dict(r) for r in leak["leaked"]]

    def _leaked_gone(self, rec: dict[str, Any]) -> None:
        """The connection closed: ended by the server unless the harness was closing it."""
        if rec.get("gone_mono_ns") is None:
            rec["gone_mono_ns"] = time.monotonic_ns()
            rec["ended_by"] = "harness" if rec.get("closing") else "server"

    async def _fill(self, attempts: int, step_s: float, record: bool = False) -> None:
        """One login every step_s; what opens is kept open (idle) and, with `record`, kept among the
        leaked: when it went idle (its login returned), when it was gone and who ended it."""
        leak, stop = self._leak, self._leak_stop
        assert leak is not None and stop is not None
        for n in range(1, attempts + 1):
            started = time.monotonic()
            rec, conn = await self._attempt()
            rec["attempt"] = n
            if conn is not None:
                self._keep(conn)
                leak["opened"] += 1
                if record:
                    held = {"attempt": n, "pid": int(conn.get_server_pid()), "idle_mono_ns": time.monotonic_ns(),
                            "gone_mono_ns": None, "ended_by": None}
                    leak["leaked"].append(held)
                    conn.add_termination_listener(lambda c, held=held: self._leaked_gone(held))
            leak["attempts"].append(rec)
            if n == attempts:
                return
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop.wait(), max(0.0, step_s - (time.monotonic() - started)))
            if stop.is_set():
                return

    async def leak_relogin(self) -> dict[str, Any]:
        leak = self._leak
        if leak is None:
            raise RuntimeError("no leak was started in this process")
        rec, conn = await self._attempt()
        if conn is not None:              # it only shows the slot is free again: closed at once
            with contextlib.suppress(Exception):
                await asyncio.wait_for(conn.close(), STOP_TIMEOUT_S)
        leak["relogin"] = dict(rec)
        return rec

    def _storm_process(self, login: Any, cap: int) -> StormProcess:
        """One storm process logging in as `login`, with at most `cap` attempts in flight."""
        return StormProcess(storm_login, (login.host, int(login.port), login.dbname, login.user), cap)

    async def _start_storm(self, login: Any, caps: Sequence[int]) -> list[int]:
        """The storm processes, one per share of the cap, idle until the run sets a rate; their pids. Kept
        before they start, so a failed start stops those that did."""
        procs = tuple(self._storm_process(login, cap) for cap in caps)
        self._storm_procs = procs
        return await start_all(procs)

    async def set_storm_rate(self, rate_per_s: float, level: int) -> None:
        """Each storm process an equal share of the rate (each has its own core)."""
        procs = self._storm_procs
        if self._leak is None or not procs:
            raise RuntimeError("no storm was started in this process")
        await asyncio.gather(*(p.set_rate(rate_per_s / len(procs), level) for p in procs))

    async def _storm_finish(self) -> None:
        """Stops the storm processes (if any) and keeps their final counters, added up, in the leak's
        state; when one could not report them, the counts so far stay and the state says so."""
        procs, self._storm_procs = self._storm_procs, ()
        if not procs:
            return
        finals = await asyncio.gather(*(p.stop() for p in procs))
        leak = self._leak
        if leak is None:
            return
        storm = leak["storm"]
        missing = sum(1 for f in finals if f is None)
        if missing:
            storm["error"] = f"{missing} of {len(finals)} storm processes ended without reporting their counters"
            return
        storm.update(merge_states([dict(f) for f in finals if f is not None]))

    async def storm_pilot(self, *, limit: int, steps: Sequence[tuple[int, int]], step_s: float,
                          stop: Callable[[list[dict[str, Any]]], bool] | None = None) -> list[dict[str, Any]]:
        """Fill the limit, then for each (processes, attempts in flight per process) step that many storm
        processes -- the run's own kind -- make attempts as fast as that allows for step_s, at the same
        time (pilot_step). After each step `stop(steps so far)` may end the pilot."""
        held: list[asyncpg.Connection] = []
        procs: list[StormProcess] = []
        results: list[dict[str, Any]] = []
        login = self.node.leak
        try:
            for _ in range(limit):
                rec, conn = await self._attempt(login)
                if conn is None:
                    raise RuntimeError(f"the pilot could not fill the leak login's limit: {rec.get('error')}")
                held.append(conn)
            procs = [self._storm_process(login, 1) for _ in range(max((n for n, _ in steps), default=0))]
            await start_all(procs)
            for n, k in steps:
                bursts = await asyncio.gather(*(p.burst(k, step_s) for p in procs[:n]))
                results.append(pilot_step(n, k, list(bursts)))
                if stop is not None and stop(results):
                    break
        finally:
            await asyncio.gather(*(p.stop() for p in procs), return_exceptions=True)
            for c in held:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(c.close(), STOP_TIMEOUT_S)
        return results

    async def leak_state(self) -> dict[str, Any]:
        leak = self._leak
        if leak is None:
            return {"started": False}
        if self._storm_procs and not leak["stopped"]:
            with contextlib.suppress(Exception):      # while they run: their counters so far, added up
                lives = await asyncio.gather(*(p.state() for p in self._storm_procs))
                leak["storm"].update(merge_states([dict(x) for x in lives]))
        storm = leak["storm"]
        return {"started": True, "mode": leak["mode"], "login": leak["login"], "limit": leak["limit"],
                "stopped": leak["stopped"], "relogin": None if leak["relogin"] is None else dict(leak["relogin"]),
                "started_mono_ns": leak["started_mono_ns"], "stopped_mono_ns": leak["stopped_mono_ns"],
                "opened": leak["opened"], "attempts": list(leak["attempts"]),
                "leaked": [dict(r) for r in leak["leaked"]], "warehouse": leak["warehouse"],
                "samples": list(leak["samples"]),
                "storm": {"cap": storm["cap"], "caps": list(storm["caps"]), "levels": [dict(lv) for lv in storm["levels"]],
                          "attempts": list(storm["attempts"]), "load": list(storm["load"]), "pids": list(storm["pids"]),
                          **({"error": storm["error"]} if storm.get("error") else {})}}

    async def stop_leak(self) -> dict[str, Any]:
        tasks, self._leak_tasks = list(self._leak_tasks), ()
        conns, self._leak_conns = list(self._leak_conns), ()
        if self._leak_stop is not None:
            self._leak_stop.set()
        await self._storm_finish()
        leak = self._leak
        if leak is not None and not leak["stopped"]:
            for rec in leak["leaked"]:
                rec["closing"] = True
        if not tasks and not conns:
            if leak is not None and not leak["stopped"]:
                leak["stopped"], leak["stopped_mono_ns"] = True, time.monotonic_ns()
            return {"stopped": False, "note": "no leak was running in this process"}
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        closed = cut = 0
        for c in conns:
            if c.is_closed():
                closed += 1
                continue
            try:
                await asyncio.wait_for(c.close(), STOP_TIMEOUT_S)    # an open transaction is rolled back
                closed += 1
            except Exception:  # noqa: BLE001 -- cut off; the server backstop (revert) ends it
                c.terminate()
                cut += 1
        if leak is not None and not leak["stopped"]:
            leak["stopped"], leak["stopped_mono_ns"] = True, time.monotonic_ns()
        await self._close_leak_sampler()
        return {"stopped": True, "sessions_closed": closed, "sessions_cut_off": cut}

    async def revert_leak(self) -> dict[str, Any]:
        detail: dict[str, Any] = {"in_process": await self.stop_leak()}
        remaining = await self._leak_tagged()
        detail["terminated_on_server"] = 0
        if remaining:
            # another role's sessions: ended as the cluster's OS user (a superuser on the local socket)
            try:
                async with RemoteHost(self.node.ssh) as host:
                    r = await host.run(self._psql_as_os_user(TERMINATE_SQL), timeout_s=15.0, check=False)
                detail["terminated_on_server"] = int(r.stdout.strip() or 0) if r.exit_status == 0 else 0
                if r.exit_status != 0:
                    detail["terminate_error"] = (r.stderr or r.stdout).strip()[:300]
            except Exception as exc:  # noqa: BLE001 -- recorded; what is left is read back below
                detail["terminate_error"] = f"{type(exc).__name__}: {exc}"
            for _ in range(SERVER_GONE_POLLS):
                remaining = await self._leak_tagged()
                if not remaining:
                    break
                await asyncio.sleep(SERVER_GONE_PAUSE_S)
        detail["sessions_remaining"] = remaining
        if remaining:
            raise RuntimeError(f"{remaining} leak session(s) ({LEAK_APPLICATION_NAME}) still open after the revert"
                               f"{'; ' + detail['terminate_error'] if detail.get('terminate_error') else ''}")
        return detail

    async def _leak_tagged(self) -> int:
        conn = await self._connect(timeout_s=CONNECT_TIMEOUT_S)
        try:
            return int(await conn.fetchval(TAGGED_SQL))
        finally:
            await conn.close()

    async def leak_leftovers(self) -> dict[str, Any]:
        return {"sessions": await self._leak_tagged()}
