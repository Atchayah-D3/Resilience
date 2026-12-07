"""Against a REAL PostgreSQL/ShaktiDB: what happens on the server when a client gives up on a
statement that waits for a lock. Skipped unless a throw-away test database is named (never the
lab target):
    RESILIENCE_TEST_PG=127.0.0.1:55433/resilience/tester .venv/bin/python -m pytest tests/test_session_abandon_db.py -q

close() (terminate) ends only the client's side: the server process keeps waiting with its
connection slot and, when the lock is released, still runs and commits the statement.
abandon() asks the server to stop it first: the process ends at once and nothing is committed."""
from __future__ import annotations

import asyncio
import os
import time

import asyncpg
import pytest

from resilience_tests.adapters.postgresql.adapter import PostgreSQLAdapter
from resilience_tests.control.profile import DbEndpoint
from tests.test_adapter_seam import NODE

TARGET = os.environ.get("RESILIENCE_TEST_PG")
pytestmark = pytest.mark.skipif(not TARGET, reason="RESILIENCE_TEST_PG (host:port/db/user of a throw-away database) not set")

TABLE = "resilience_abandon_test"


def _endpoint() -> DbEndpoint:
    hostport, db, user = TARGET.split("/")
    host, port = hostport.split(":")
    return DbEndpoint(host=host, port=int(port), dbname=db, user=user)


async def _connect():
    ep = _endpoint()
    return await asyncpg.connect(host=ep.host, port=ep.port, database=ep.dbname, user=ep.user)


async def _gone(conn, pid: int, within_s: float) -> bool:
    deadline = time.monotonic() + within_s
    while time.monotonic() < deadline:
        if not await conn.fetchval("SELECT count(*) FROM pg_stat_activity WHERE pid = $1", pid):
            return True
        await asyncio.sleep(0.1)
    return False


async def _give_up(how: str) -> tuple[bool, int]:
    """A row is locked by `holder`; a workload session's UPDATE waits for it and is given up after
    0.5 s with `how`. Returns (server process gone within 1.5 s while the lock is still held,
    the row's value after the lock is released and every process has ended)."""
    ep = _endpoint()
    admin, holder = await _connect(), await _connect()
    try:
        await admin.execute(f"DROP TABLE IF EXISTS {TABLE}")
        await admin.execute(f"CREATE TABLE {TABLE} (id int PRIMARY KEY, v int NOT NULL)")
        await admin.execute(f"INSERT INTO {TABLE} VALUES (1, 0)")
        tx = holder.transaction()
        await tx.start()
        await holder.execute(f"UPDATE {TABLE} SET v = v WHERE id = 1")      # holds the row lock

        adapter = PostgreSQLAdapter(NODE.model_copy(update={"db": ep, "client": ep}))
        session = await adapter.session(timeout_s=5.0)
        pid = await session._conn.fetchval("SELECT pg_backend_pid()")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):                                   # the clerk's TXN_TIMEOUT_S
                await session._conn.execute(f"UPDATE {TABLE} SET v = v + 1 WHERE id = 1")
        if how == "abandon":
            await session.abandon(2.0)
        else:
            await session.close()
        gone_while_locked = await _gone(admin, pid, 1.5)

        await tx.rollback()                                                    # the lock is released
        await _gone(admin, pid, 5.0)
        value = await admin.fetchval(f"SELECT v FROM {TABLE} WHERE id = 1")
        return gone_while_locked, value
    finally:
        await admin.execute(f"DROP TABLE IF EXISTS {TABLE}")
        await holder.close()
        await admin.close()


def test_closing_alone_leaves_the_server_process_waiting_and_it_commits_later():
    """The behaviour fix 1 removes (documented, so a change in asyncpg or the server shows)."""
    gone_while_locked, value = asyncio.run(_give_up("close"))
    assert not gone_while_locked            # kept its slot and its place in the lock queue
    assert value == 1                       # ran and committed after the client had given up


def test_abandon_stops_the_statement_and_ends_the_server_process():
    gone_while_locked, value = asyncio.run(_give_up("abandon"))
    assert gone_while_locked                # slot freed at once, out of the lock queue
    assert value == 0                       # the given-up statement was never committed
