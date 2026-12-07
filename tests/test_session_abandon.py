"""PostgreSQLSession.abandon: after the workload's time-out, the server is asked to stop the
statement (asyncpg's pending cancel request is let through by a graceful close) before the
connection is closed; a server that does not answer in time is cut off as before."""
from __future__ import annotations

import asyncio

from resilience_tests.adapters.postgresql.adapter import PostgreSQLSession


class FakeConn:
    def __init__(self, close_error: BaseException | None = None) -> None:
        self.calls: list = []
        self.close_error = close_error

    async def close(self, *, timeout=None):
        self.calls.append(("close", timeout))
        if self.close_error is not None:
            raise self.close_error

    def terminate(self):
        self.calls.append(("terminate",))

    def is_closed(self):
        return bool(self.calls)


def test_abandon_closes_gracefully_so_the_pending_cancel_is_sent():
    conn = FakeConn()
    asyncio.run(PostgreSQLSession(conn).abandon(2.0))
    # terminate() would cancel asyncpg's background cancel request before it is sent
    assert conn.calls == [("close", 2.0)]


def test_abandon_cuts_the_connection_when_the_server_does_not_answer_in_time():
    conn = FakeConn(close_error=TimeoutError())
    asyncio.run(PostgreSQLSession(conn).abandon(2.0))
    assert conn.calls == [("close", 2.0), ("terminate",)]


def test_abandon_cuts_the_connection_when_it_is_already_broken():
    conn = FakeConn(close_error=ConnectionResetError())
    asyncio.run(PostgreSQLSession(conn).abandon(2.0))
    assert conn.calls[-1] == ("terminate",)
